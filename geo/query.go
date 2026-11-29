// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
	"github.com/prometheus/prometheus/model/labels"
)

// ErrInvalidArgument identifies a type, schema or argument error in the expression.
var ErrInvalidArgument = errors.New("invalid Geo query argument")

// ErrQuery identifies an execution error involving stored data or ambiguous labels.
var ErrQuery = errors.New("geo query evaluation failed")

// ErrQueryLimit identifies an exhausted request-wide query budget.
var ErrQueryLimit = errors.New("geo query budget exhausted")

// QueryLimits bounds cumulative reads and work, and the live intermediate memory of a query.
type QueryLimits struct {
	MaxSeries, MaxObservations, MaxMembers, MaxResults, MaxBytes int
}

// DefaultQueryLimits supplies bounded defaults for Geo queries.
func DefaultQueryLimits() QueryLimits {
	return QueryLimits{MaxSeries: 50000, MaxObservations: 100000, MaxMembers: 1000000, MaxResults: 1000000, MaxBytes: 64 << 20}
}

// Query evaluates sequential stages on one immutable snapshot with shared budgets.
type Query struct {
	view        View
	schemas     map[string]MetricSchema
	left        QueryLimits
	memoryMu    sync.Mutex
	memoryLeft  int
	readBuffers int
}

// NewQuery constructs a request-scoped execution context. Schemas are read-only.
func NewQuery(v View, schemas map[string]MetricSchema, limits QueryLimits) *Query {
	return &Query{view: v, schemas: schemas, left: limits, memoryLeft: limits.MaxBytes}
}

// ReserveBytes accounts live intermediate memory before allocation.
func (q *Query) ReserveBytes(n int) error {
	q.memoryMu.Lock()
	defer q.memoryMu.Unlock()
	return spend(&q.memoryLeft, uint64(n), "live bytes")
}

// ReleaseBytes returns a previous reservation to the request.
func (q *Query) ReleaseBytes(n int) {
	q.memoryMu.Lock()
	q.memoryLeft += n
	q.memoryMu.Unlock()
}

// Reserve transient WAL/block buffers against the same live budget as materialized stages.
func (q *Query) reserveRead(n uint64) error {
	if n > math.MaxInt {
		return fmt.Errorf("%w: read buffer", ErrQueryLimit)
	}
	if err := q.ReserveBytes(int(n)); err != nil {
		return err
	}
	q.readBuffers += int(n)
	return nil
}

func (q *Query) releaseRead() {
	q.ReleaseBytes(q.readBuffers)
	q.readBuffers = 0
}

// Label content may be stored in a symbol table. Count expanded bytes when
// reserving memory for keys that outlive their source label representation.
func labelContentBytes(ls labels.Labels) int {
	size := 0
	ls.Range(func(l labels.Label) { size += len(l.Name) + len(l.Value) + 2 })
	return size
}

// Sample is a floating-point projection with business labels.
type Sample struct {
	Labels labels.Labels
	Value  float64
}

// Attributes retains the typed wire values until the HTTP boundary.
type Attributes map[string]*writepb.Attribute

// MarshalJSON preserves numbers, strings, missing fields and nonfinite numbers.
func (a Attributes) MarshalJSON() ([]byte, error) {
	out := make(map[string]any, len(a))
	for k, attr := range a {
		switch v := attr.GetValue().(type) {
		case *writepb.Attribute_Text:
			out[k] = v.Text
		case *writepb.Attribute_Number:
			if math.IsNaN(v.Number) || math.IsInf(v.Number, 0) {
				out[k] = map[string]string{"number": strconv.FormatFloat(v.Number, 'g', -1, 64)}
			} else {
				out[k] = v.Number
			}
		default:
			return nil, fmt.Errorf("%w: invalid stored attribute %s", ErrQuery, k)
		}
	}
	return json.Marshal(out)
}

// QueryPoint is an original member including its optional attributes.
type QueryPoint struct {
	X     float64    `json:"x"`
	Y     float64    `json:"y"`
	Attrs Attributes `json:"attrs,omitempty"`
}

// Observation retains the original timestamp and ordered selection of members.
type Observation struct {
	Labels labels.Labels `json:"labels"`
	Time   int64         `json:"observation_ms"`
	Type   string        `json:"geometry"`
	CRS    string        `json:"crs"`
	Attrs  Attributes    `json:"attrs,omitempty"`
	Points []QueryPoint  `json:"points"`
}

// Diagnostic describes a matching sequence lacking a recent observation.
type Diagnostic struct {
	Labels          labels.Labels `json:"labels"`
	Code            string        `json:"code"`
	ObservationTime *int64        `json:"observation_ms,omitempty"`
}

// GeometryResult contains immutable rows and the schema binding for empty results.
// A consumer must release its reference after the last use.
type GeometryResult struct {
	Observations []Observation `json:"observations"`
	Diagnostics  []Diagnostic  `json:"diagnostics"`
	schemas      map[string]MetricSchema
	zeroPoints   []labels.Labels
	query        *Query
	parent       *GeometryResult
	held, refs   int
	released     bool
}

func (q *Query) geometry(schemas map[string]MetricSchema, parent *GeometryResult) *GeometryResult {
	g := &GeometryResult{query: q, schemas: schemas, parent: parent, refs: 1, Observations: []Observation{}, Diagnostics: []Diagnostic{}}
	if parent != nil {
		parent.refs++
	}
	return g
}

func (g *GeometryResult) reserve(n int) error {
	if err := g.query.ReserveBytes(n); err != nil {
		return err
	}
	g.held += n
	return nil
}

// Release drops the caller's reference, preserving storage still used by child results.
func (g *GeometryResult) Release() {
	if g != nil && !g.released {
		g.released = true
		g.drop()
	}
}

func (g *GeometryResult) drop() {
	for g != nil {
		g.refs--
		if g.refs > 0 {
			return
		}
		g.query.ReleaseBytes(g.held)
		p := g.parent
		g.Observations = nil
		g.Diagnostics = nil
		g.zeroPoints = nil
		g.schemas = nil
		g.parent = nil
		g = p
	}
}

// Bind resolves the declared metric set for a selector, even when storage is empty.
// Returned schemas belong to the immutable request snapshot.
func (q *Query) Bind(matchers []*labels.Matcher, maxAgeMS *int64) (map[string]MetricSchema, error) {
	if maxAgeMS != nil && *maxAgeMS < 0 {
		return nil, fmt.Errorf("%w: negative freshness", ErrInvalidArgument)
	}
	for _, m := range matchers {
		if m.Name == labels.MetricName && m.Type == labels.MatchEqual {
			if _, ok := q.schemas[m.Value]; !ok {
				return nil, fmt.Errorf("%w: undeclared Geo metric %q", ErrInvalidArgument, m.Value)
			}
		}
	}
	chosen := map[string]MetricSchema{}
	for name, s := range q.schemas {
		matches := true
		for _, m := range matchers {
			if m.Name == labels.MetricName && !m.Matches(name) {
				matches = false
				break
			}
		}
		if !matches {
			continue
		}
		if maxAgeMS == nil && s.MaxAge == nil {
			return nil, fmt.Errorf("%w: metric %q needs max_age or geo_latest(selector, age)", ErrInvalidArgument, name)
		}
		chosen[name] = s
	}
	return chosen, nil
}

// ReadFiltered selects the latest complete observation at or before atMS, using the
// metric freshness when maxAgeMS is nil. Predicates run in order during decoding.
// Only surviving members and the business keys of valid zero-hit observations remain live.
func (q *Query) ReadFiltered(ctx context.Context, matchers []*labels.Matcher, atMS int64, maxAgeMS *int64, predicates []Predicate) (_ *GeometryResult, retErr error) {
	chosen, err := q.Bind(matchers, maxAgeMS)
	if err != nil {
		return nil, err
	}
	plan, err := q.prepareFilters(ctx, chosen, predicates)
	if err != nil {
		return nil, err
	}
	defer q.ReleaseBytes(plan.held)
	result := q.geometry(chosen, nil)
	defer func() {
		if retErr != nil {
			result.Release()
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(chosen) == 0 {
		return result, nil
	}
	s := q.view.s
	if s == nil {
		return nil, fmt.Errorf("%w: GeoStore is unavailable", ErrQuery)
	}
	if s.metrics != nil {
		before, start := q.left, time.Now()
		defer func() { s.metrics.observeQuery("latest", start, before, q.left, retErr) }()
	}
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()
	if s.closed {
		return nil, errClosed
	}
	selected := map[string]labels.Labels{}
	indexBytes := 0
	defer func() { q.ReleaseBytes(indexBytes) }()
	err = q.visitVisibleSeries(ctx, func(name string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, ok := selected[name]; ok {
			return nil
		}
		if err := spend(&q.left.MaxBytes, uint64(len(name)), "series index bytes"); err != nil {
			return err
		}
		temporary := 96 + len(name)*2
		if err := q.ReserveBytes(temporary); err != nil {
			return err
		}
		defer q.ReleaseBytes(temporary)
		var ls labels.Labels
		if err := json.Unmarshal([]byte(name), &ls); err != nil {
			return err
		}
		if _, ok := chosen[ls.Get(labels.MetricName)]; !ok || !matchesSeries(ls, matchers) {
			return nil
		}
		if err := spend(&q.left.MaxSeries, 1, "series"); err != nil {
			return err
		}
		if err := q.ReserveBytes(96 + len(name)); err != nil {
			return err
		}
		indexBytes += 96 + len(name)
		if err := result.reserve(32 + labelContentBytes(ls)); err != nil {
			return err
		}
		selected[name] = ls
		return nil
	})
	if err != nil {
		return nil, err
	}
	for name, ls := range selected {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		schema := chosen[ls.Get(labels.MetricName)]
		var age int64
		if maxAgeMS != nil {
			age = *maxAgeMS
		} else {
			age = time.Duration(*schema.MaxAge).Milliseconds()
		}
		key, ok, err := q.latest(ctx, name, atMS)
		if err != nil {
			return nil, err
		}
		if !ok || (atMS >= math.MinInt64+age && key.time < atMS-age) {
			d := Diagnostic{Labels: ls, Code: "missing"}
			if ok {
				d.Code = "stale"
				d.ObservationTime = &key.time
			}
			if err := result.reserve(80); err != nil {
				return nil, err
			}
			result.Diagnostics = append(result.Diagnostics, d)
			continue
		}
		if err := q.readObservation(ctx, key, name, ls, schema, result, plan); err != nil {
			return nil, err
		}
	}
	if len(selected) == 0 {
		if ls, ok := expectedKey(chosen, matchers); ok {
			if err := result.reserve(96 + labelContentBytes(ls)); err != nil {
				return nil, err
			}
			result.Diagnostics = append(result.Diagnostics, Diagnostic{Labels: ls, Code: "missing"})
		}
	}
	slices.SortFunc(result.Observations, func(a, b Observation) int { return labels.Compare(a.Labels, b.Labels) })
	slices.SortFunc(result.Diagnostics, func(a, b Diagnostic) int { return labels.Compare(a.Labels, b.Labels) })
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func (q *Query) readObservation(ctx context.Context, key blockKey, name string, ls labels.Labels, schema MetricSchema, result *GeometryResult, plan filterPlan) error {
	defer q.releaseRead()
	record, n, err := q.view.s.log.readQueryRecord(ctx, key.lsn, q)
	if err != nil {
		return err
	}
	if record.Series != name || record.Time != key.time {
		return fmt.Errorf("%w: index mismatch for %s", ErrQuery, ls)
	}
	if err := q.reserveRead(uint64(4*len(record.Body) + 96*n)); err != nil {
		return err
	}
	var obs writepb.Observation
	if err := proto.Unmarshal(record.Body, &obs); err != nil {
		return fmt.Errorf("%w: %s at %d: %w", ErrQuery, ls, key.time, err)
	}
	if err := validateAttributes(obs.Attrs, schema.ObservationAttributes, true); err != nil {
		return fmt.Errorf("%w: %s at %d: %w", ErrQuery, ls, key.time, err)
	}
	row := Observation{Labels: ls, Time: record.Time, CRS: record.CRS, Attrs: obs.Attrs, Points: []QueryPoint{}}
	var points []*writepb.Point
	switch {
	case schema.Geometry == "point" && obs.GetPoint() != nil:
		row.Type = "Point"
		points = []*writepb.Point{obs.GetPoint()}
	case schema.Geometry == "multipoint" && obs.GetMultipoint() != nil:
		row.Type = "MultiPoint"
		points = obs.GetMultipoint().Points
	default:
		return fmt.Errorf("%w: %s at %d: observation shape conflicts with declared %s", ErrQuery, ls, key.time, schema.Geometry)
	}
	if err := plan.checkScan(&row); err != nil {
		return err
	}
	for _, p := range points {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := validatePoint(p, schema.PointAttributes); err != nil {
			return fmt.Errorf("%w: %s at %d: %w", ErrQuery, ls, key.time, err)
		}
		point := QueryPoint{X: p.GetX(), Y: p.GetY(), Attrs: p.Attrs}
		if err := result.keepMember(ctx, plan, &row, point, true); err != nil {
			return err
		}
	}
	return result.finishRow(row, true)
}

// A fully specified declared identity can diagnose a source which has never reported.
func expectedKey(chosen map[string]MetricSchema, matchers []*labels.Matcher) (labels.Labels, bool) {
	equal := make(map[string]string, len(matchers))
	for _, m := range matchers {
		if m.Type != labels.MatchEqual || m.Value == "" {
			return labels.EmptyLabels(), false
		}
		if v, ok := equal[m.Name]; ok && v != m.Value {
			return labels.EmptyLabels(), false
		}
		equal[m.Name] = m.Value
	}
	s := chosen[equal[labels.MetricName]]
	if len(s.IdentityLabels) == 0 {
		return labels.EmptyLabels(), false
	}
	for _, k := range s.IdentityLabels {
		if equal[k] == "" {
			return labels.EmptyLabels(), false
		}
	}
	return labels.FromMap(equal), true
}

func spend(left *int, n uint64, what string) error {
	if *left < 0 || n > uint64(*left) {
		return fmt.Errorf("%w: %s", ErrQueryLimit, what)
	}
	*left -= int(n)
	return nil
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

func matchesSeries(ls labels.Labels, matchers []*labels.Matcher) bool {
	for _, m := range matchers {
		if !m.Matches(ls.Get(m.Name)) {
			return false
		}
	}
	return true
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
