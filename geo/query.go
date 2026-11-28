// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/plan"
	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/schema"
)

// ErrQuery identifies an undefined numeric projection or an incompatible field type.
var ErrQuery = errors.New("geo query evaluation failed")

// ErrQueryLimit identifies an exhausted request-wide query budget.
var ErrQueryLimit = errors.New("geo query budget exhausted")

// QueryLimits bounds the cumulative work and results of one query, including
// all evaluations of its projections across range and subquery steps.
type QueryLimits struct {
	MaxSeries, MaxObservations, MaxMembers, MaxResults, MaxBytes int
}

// DefaultQueryLimits returns the initial Geo query budgets.
func DefaultQueryLimits() QueryLimits {
	return QueryLimits{MaxSeries: 50000, MaxObservations: 100000, MaxMembers: 1000000, MaxResults: 1000000, MaxBytes: 64 << 20}
}

// Query evaluates steps against one immutable snapshot and one schema snapshot.
type Query struct {
	view       View
	schemas    map[string]MetricSchema
	mu         sync.Mutex
	left       QueryLimits
	selections map[*plan.Expr]*querySelection
}

// NewQuery constructs a request-scoped execution context. Schemas are read-only.
func NewQuery(v View, schemas map[string]MetricSchema, limits QueryLimits) *Query {
	return &Query{view: v, schemas: schemas, left: limits, selections: map[*plan.Expr]*querySelection{}}
}

// Count is a numeric projection carrying the stable business labels.
type Count struct {
	Labels labels.Labels
	Value  float64
}

// QueryPoint is a selected original member of a spatial observation.
type QueryPoint struct {
	X     float64        `json:"x"`
	Y     float64        `json:"y"`
	Attrs map[string]any `json:"attrs,omitempty"`
}

// Observation preserves the original timestamp, geometry type, CRS, observation
// attributes, and the ordered subset of matching members.
type Observation struct {
	Labels labels.Labels  `json:"labels"`
	Time   int64          `json:"observation_ms"`
	Type   string         `json:"geometry"`
	CRS    string         `json:"crs"`
	Attrs  map[string]any `json:"attrs,omitempty"`
	Points []QueryPoint   `json:"points"`
}

// Diagnostic gives the reason an otherwise eligible observation is unknown.
type Diagnostic struct {
	Labels          labels.Labels `json:"labels"`
	Code            string        `json:"code"`
	ObservationTime *int64        `json:"observation_ms,omitempty"`
}

// GeometryResult includes successfully evaluated observations and per-key diagnostics.
type GeometryResult struct {
	Observations []Observation `json:"observations"`
	Diagnostics  []Diagnostic  `json:"diagnostics"`
}

// Count projects the plan to numeric values at the given selector reference time.
func (q *Query) Count(ctx context.Context, p *plan.Expr, referenceMS int64) ([]Count, error) {
	_, counts, err := q.evaluate(ctx, p, referenceMS, true)
	return counts, err
}

// Geometry preserves original observations even when their selected member list is empty.
func (q *Query) Geometry(ctx context.Context, p *plan.Expr, referenceMS int64) (GeometryResult, error) {
	res, _, err := q.evaluate(ctx, p, referenceMS, false)
	return res, err
}

func spend(left *int, n uint64, what string) error {
	if *left < 0 || n > uint64(*left) {
		return fmt.Errorf("%w: %s", ErrQueryLimit, what)
	}
	*left -= int(n)
	return nil
}

type querySelection struct {
	labels   map[string]labels.Labels
	names    []string
	expected labels.Labels
	fixed    bool
}

// Only matching label sets occupy the candidate budget. The labels of other
// visible series of the same metric help infer its identity dimensions.
func (q *Query) selectSeries(ctx context.Context, p *plan.Expr) (*querySelection, error) {
	if sel := q.selections[p]; sel != nil {
		return sel, nil
	}
	catalog := map[string]labels.Labels{}
	equals := map[string]string{}
	coversVisible := true
	var metric string
	for _, m := range p.Matchers {
		if m.Type == labels.MatchEqual {
			equals[m.Name] = m.Value
			if m.Name == labels.MetricName {
				metric = m.Value
			}
		}
	}
	if metric != "" {
		if err := q.checkFields(metric, p.Filters); err != nil {
			return nil, err
		}
	}
	visit := func(name string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, ok := catalog[name]; ok {
			return nil
		}
		var ls labels.Labels
		if err := json.Unmarshal([]byte(name), &ls); err != nil {
			return fmt.Errorf("decode stored series labels: %w", err)
		}
		if coversVisible && metric != "" && ls.Get(labels.MetricName) == metric && len(q.schemas[metric].IdentityLabels) == 0 {
			ls.Range(func(l labels.Label) {
				if !schema.IsMetadataLabel(l.Name) && equals[l.Name] == "" {
					coversVisible = false
				}
			})
		}
		if matchesSeries(ls, p.Matchers) {
			if err := spend(&q.left.MaxBytes, uint64(len(name)), "candidate bytes"); err != nil {
				return err
			}
			if err := spend(&q.left.MaxSeries, 1, "candidate series"); err != nil {
				return err
			}
			catalog[name] = ls
		}
		return nil
	}
	if err := q.visitVisibleSeries(ctx, visit); err != nil {
		return nil, err
	}
	sel := &querySelection{labels: catalog, names: slices.Sorted(maps.Keys(catalog))}
	sel.expected, sel.fixed = q.expected(p.Matchers, coversVisible)
	q.selections[p] = sel
	return sel, nil
}

// visitVisibleSeries visits the union of the snapshot's active and sealed
// series. A series present in both or in several blocks may be visited again.
func (q *Query) visitVisibleSeries(ctx context.Context, visit func(string) error) error {
	s := q.view.s
	s.indexMu.RLock()
	cut := min(s.sealed, q.view.lsn)
	for name, idx := range s.series {
		if idx.first <= q.view.lsn {
			if err := visit(name); err != nil {
				s.indexMu.RUnlock()
				return err
			}
		}
	}
	s.indexMu.RUnlock()
	if cut > 0 {
		if err := s.log.visitSeries(ctx, cut, visit); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (q *Query) expected(matchers []*labels.Matcher, coversVisible bool) (labels.Labels, bool) {
	equalities := map[string]string{}
	business := false
	for _, m := range matchers {
		if m.Type != labels.MatchEqual || m.Value == "" {
			return labels.EmptyLabels(), false
		}
		if v, ok := equalities[m.Name]; ok && v != m.Value {
			return labels.EmptyLabels(), false
		}
		equalities[m.Name] = m.Value
		if !schema.IsMetadataLabel(m.Name) {
			business = true
		}
	}
	metric := equalities[labels.MetricName]
	if !business || metric == "" {
		return labels.EmptyLabels(), false
	}
	if keys := q.schemas[metric].IdentityLabels; len(keys) > 0 {
		for _, k := range keys {
			if equalities[k] == "" {
				return labels.EmptyLabels(), false
			}
		}
	} else if !coversVisible {
		return labels.EmptyLabels(), false
	}

	return labels.FromMap(equalities), true
}

func matchesSeries(ls labels.Labels, matchers []*labels.Matcher) bool {
	for _, m := range matchers {
		if !m.Matches(ls.Get(m.Name)) {
			return false
		}
	}
	return true
}

func (q *Query) checkFields(metric string, filters []plan.Filter) error {
	fields := q.schemas[metric].PointAttributes
	for _, f := range filters {
		kind := fields[f.Field]
		if kind != "" && ((f.Op == "geo_attr_ge" && kind != "float64") || (f.Op == "geo_attr_eq" && kind != "string")) {
			return fmt.Errorf("%w: %s.%s is declared as %s", ErrQuery, metric, f.Field, kind)
		}
	}
	return nil
}

func (q *Query) evaluate(ctx context.Context, p *plan.Expr, t int64, numeric bool) (_ GeometryResult, _ []Count, retErr error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.view.s
	if s.metrics != nil {
		before, start := q.left, time.Now()
		defer func() { s.metrics.observeQuery(queryKind(p, numeric), start, before, q.left, retErr) }()
	}
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()
	if err := ctx.Err(); err != nil {
		return GeometryResult{}, nil, err
	}
	if s.closed {
		return GeometryResult{}, nil, errClosed
	}
	if p == nil || p.Window < 0 || (p.History && p.Window == 0) {
		return GeometryResult{}, nil, fmt.Errorf("%w: invalid observation window", ErrQuery)
	}
	selection, err := q.selectSeries(ctx, p)
	if err != nil {
		return GeometryResult{}, nil, err
	}
	expected, fixed := selection.expected, selection.fixed
	result := GeometryResult{Observations: []Observation{}, Diagnostics: []Diagnostic{}}
	var counts []Count
	seen := map[string]struct{}{}
	for _, name := range selection.names {
		if err := ctx.Err(); err != nil {
			return GeometryResult{}, nil, err
		}
		ls := selection.labels[name]
		if err := q.checkFields(ls.Get(labels.MetricName), p.Filters); err != nil {
			return GeometryResult{}, nil, err
		}
		count, known, err := q.evaluateSeries(ctx, p, t, numeric, fixed, name, ls, &result)
		if err != nil {
			return GeometryResult{}, nil, err
		}
		if numeric && known {
			if err := spend(&q.left.MaxResults, 1, "results"); err != nil {
				return GeometryResult{}, nil, err
			}
			business := ls.DropReserved(schema.IsMetadataLabel)
			key := string(business.Bytes(nil))
			if err := spend(&q.left.MaxBytes, uint64(len(key))+16, "result bytes"); err != nil {
				return GeometryResult{}, nil, err
			}
			if _, exists := seen[key]; exists {
				return GeometryResult{}, nil, fmt.Errorf("%w: duplicate projected labels %s", ErrQuery, business)
			}
			seen[key] = struct{}{}
			counts = append(counts, Count{Labels: business, Value: float64(count)})
		}
	}
	if len(selection.names) == 0 && fixed {
		if err := q.checkFields(expected.Get(labels.MetricName), p.Filters); err != nil {
			return GeometryResult{}, nil, err
		}
		if err := q.diagnose(&result, numeric, fixed, expected, "missing", nil); err != nil {
			return GeometryResult{}, nil, err
		}
	}
	return result, counts, nil
}

func (q *Query) diagnose(result *GeometryResult, numeric, fixed bool, ls labels.Labels, code string, at *int64) error {
	if numeric {
		if fixed {
			return fmt.Errorf("%w: %s %s", ErrQuery, code, ls)
		}
		return nil
	}
	if err := spend(&q.left.MaxResults, 1, "results"); err != nil {
		return err
	}
	d := Diagnostic{Labels: ls, Code: code, ObservationTime: at}
	if err := q.chargeJSON(d); err != nil {
		return err
	}
	result.Diagnostics = append(result.Diagnostics, d)
	return nil
}

func (q *Query) chargeJSON(item any) error {
	data, err := json.Marshal(item)
	if err != nil {
		return err
	}
	return spend(&q.left.MaxBytes, uint64(len(data)), "result bytes")
}

func (q *Query) evaluateSeries(ctx context.Context, p *plan.Expr, t int64, numeric, fixed bool, name string, ls labels.Labels, result *GeometryResult) (int, bool, error) {
	start := windowStart(t, p.Window, p.History)
	mint := int64(math.MinInt64)
	if p.History {
		mint = start
	}
	keys, err := q.keys(ctx, name, mint, t, !p.History)
	if err != nil {
		return 0, false, err
	}
	if len(keys) == 0 {
		return 0, false, q.diagnose(result, numeric, fixed, ls, "missing", nil)
	}
	if !p.History && keys[0].time < start {
		return 0, false, q.diagnose(result, numeric, fixed, ls, "stale", &keys[0].time)
	}
	total := 0
	known := true
	summary := numeric && len(p.Filters) == 0
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return 0, false, err
		}
		r, n, err := q.view.s.log.readQueryRecord(ctx, key.lsn, q, summary)
		if err != nil {
			return 0, false, err
		}
		if summary {
			total += n
			continue
		}
		if r.Series != name || r.Time != key.time {
			return 0, false, errors.New("geo key does not match stored observation")
		}
		if incompatibleCRS(p.Filters, r.CRS) {
			known = false
			if err := q.diagnose(result, numeric, fixed, ls, "incompatible_crs", &r.Time); err != nil {
				return 0, false, err
			}
			continue
		}
		row, hits, err := q.selectMembers(ctx, ls, r, p.Filters, numeric)
		if err != nil {
			return 0, false, err
		}
		total += hits
		if !numeric {
			if err := spend(&q.left.MaxResults, 1, "results"); err != nil {
				return 0, false, err
			}
			if err := q.chargeJSON(row); err != nil {
				return 0, false, err
			}
			result.Observations = append(result.Observations, row)
		}
	}
	return total, known, nil
}

func incompatibleCRS(filters []plan.Filter, crs string) bool {
	for _, f := range filters {
		if f.Op == "geo_bbox" && (crs == "" || crs != f.CRS) {
			return true
		}
	}
	return false
}

func (q *Query) wireMemberCount(ctx context.Context, raw []byte) (int, error) {
	count := 0
	member := func([]byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := spend(&q.left.MaxMembers, 1, "members"); err != nil {
			return err
		}
		count++
		return nil
	}
	if err := visitMessages(raw, 3, member); err != nil {
		return 0, err
	}
	err := visitMessages(raw, 4, func(mp []byte) error { return visitMessages(mp, 1, member) })
	return count, err
}

func (q *Query) selectMembers(ctx context.Context, ls labels.Labels, r Record, filters []plan.Filter, numeric bool) (Observation, int, error) {
	var obs writepb.Observation
	if err := proto.Unmarshal(r.Body, &obs); err != nil {
		return Observation{}, 0, err
	}
	var members []*writepb.Point
	var geom string
	switch g := obs.Geometry.(type) {
	case *writepb.Observation_Point:
		members = []*writepb.Point{g.Point}
		geom = "Point"
	case *writepb.Observation_Multipoint:
		members = g.Multipoint.Points
		geom = "MultiPoint"
	default:
		return Observation{}, 0, errors.New("geo observation has unknown geometry")
	}
	var row Observation
	if !numeric {
		row = Observation{Labels: ls, Time: r.Time, Type: geom, CRS: r.CRS, Attrs: attributeValues(obs.Attrs), Points: []QueryPoint{}}
	}
	hits := 0
	for _, point := range members {
		if err := ctx.Err(); err != nil {
			return Observation{}, 0, err
		}
		matched, err := pointMatches(point, filters)
		if err != nil {
			return Observation{}, 0, err
		}
		if !matched {
			continue
		}
		hits++
		if !numeric {
			if err := spend(&q.left.MaxResults, 1, "results"); err != nil {
				return Observation{}, 0, err
			}
			row.Points = append(row.Points, QueryPoint{X: point.GetX(), Y: point.GetY(), Attrs: attributeValues(point.Attrs)})
		}
	}
	return row, hits, nil
}

func pointMatches(p *writepb.Point, filters []plan.Filter) (bool, error) {
	for _, f := range filters {
		switch f.Op {
		case "geo_bbox":
			b := f.Bounds
			if p.GetX() < b[0] || p.GetX() > b[2] || p.GetY() < b[1] || p.GetY() > b[3] {
				return false, nil
			}
		case "geo_attr_ge", "geo_attr_eq":
			a := p.Attrs[f.Field]
			if a == nil {
				return false, nil
			}
			switch v := a.Value.(type) {
			case *writepb.Attribute_Number:
				if f.Op != "geo_attr_ge" {
					return false, fmt.Errorf("%w: %s has numeric value", ErrQuery, f.Field)
				}
				if !(v.Number >= f.Number) {
					return false, nil
				}
			case *writepb.Attribute_Text:
				if f.Op != "geo_attr_eq" {
					return false, fmt.Errorf("%w: %s has string value", ErrQuery, f.Field)
				}
				if v.Text != f.Text {
					return false, nil
				}
			default:
				return false, errors.New("geo attribute has no value")
			}
		default:
			return false, fmt.Errorf("%w: unknown member filter %q", ErrQuery, f.Op)
		}
	}
	return true, nil
}

// Nonfinite doubles use a tagged representation to remain distinguishable
// from ordinary string attributes in a JSON response.
func attributeValues(attrs map[string]*writepb.Attribute) map[string]any {
	if len(attrs) == 0 {
		return nil
	}
	values := make(map[string]any, len(attrs))
	for field, a := range attrs {
		switch v := a.Value.(type) {
		case *writepb.Attribute_Text:
			values[field] = v.Text
		case *writepb.Attribute_Number:
			if math.IsNaN(v.Number) || math.IsInf(v.Number, 0) {
				values[field] = map[string]string{"number": strconv.FormatFloat(v.Number, 'g', -1, 64)}
			} else {
				values[field] = v.Number
			}
		}
	}
	return values
}
