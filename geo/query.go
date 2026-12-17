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
	"strings"
	"sync"

	"github.com/prometheus/prometheus/geo/catalog"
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
	catalog                *catalog.Snapshot
	indexCredit            int
	projection             *columnProjection
	scanOrdinals           []uint32 // Sorted, query-owned grid candidates during one archived scan read.
	probes                 partProbes
	columnStats            columnReadStats
	view                   View
	schemas                map[string]MetricSchema
	singletons             map[string]map[string]MetricSchema
	left                   QueryLimits
	memoryMu               sync.Mutex
	memoryLeft             int
	readBuffers            int
	archiveSeries          string
	cacheItems, cacheBytes int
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

// Attribute is a materialized result value. Absent fields have no map entry.
// A present empty string and a numeric zero are distinct.
type Attribute struct {
	Text   string
	Number float64
	IsText bool
}
type Attributes map[string]Attribute

// MarshalJSON preserves numbers, strings, missing fields and nonfinite numbers.
// Avoid building a second interface-valued map for every selected member.
func (a Attributes) MarshalJSON() ([]byte, error) {
	buf := make([]byte, 1, 2+24*min(64, len(a)))
	buf[0] = '{'
	if len(a) <= 1 {
		for k, v := range a {
			buf = appendAttribute(buf, k, v)
		}
	} else {
		var small [6]string
		keys := small[:0]
		if len(a) > len(small) {
			keys = make([]string, 0, len(a))
		}
		for k := range a {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			buf = appendAttribute(buf, k, a[k])
		}
	}
	return append(buf, '}'), nil
}

func appendAttribute(dst []byte, name string, v Attribute) []byte {
	if len(dst) > 1 {
		dst = append(dst, ',')
	}
	dst = appendJSONText(dst, columnStringBytes(name))
	dst = append(dst, ':')
	if v.IsText {
		return appendJSONText(dst, columnStringBytes(v.Text))
	}
	return appendJSONNumber(dst, v.Number)
}

func appendJSONNumber(dst []byte, n float64) []byte {
	// Coordinates and measured values often have at most three decimal
	// places. Only use the short form when it round-trips to the same
	// binary64 value. In this range the ULP is much less than 0.001.
	if n != 0 && math.Abs(n) < 1<<35 {
		x := math.Abs(n)
		units := uint64(x*1000 + 0.5)
		if float64(units)/1000 == x {
			if n < 0 {
				dst = append(dst, '-')
			}
			dst = strconv.AppendUint(dst, units/1000, 10)
			if part := units % 1000; part != 0 {
				dst = append(dst, '.', '0'+byte(part/100))
				if part%100 != 0 {
					dst = append(dst, '0'+byte(part/10%10))
					if part%10 != 0 {
						dst = append(dst, '0'+byte(part%10))
					}
				}
			}
			return dst
		}
	}
	switch {
	case math.IsNaN(n), math.IsInf(n, 0):
		dst = append(dst, `{"number":"`...)
		dst = strconv.AppendFloat(dst, n, 'g', -1, 64)
		return append(dst, '"', '}')
	case n == 0 || math.Abs(n) >= 1e-6 && math.Abs(n) < 1e21:
		return strconv.AppendFloat(dst, n, 'f', -1, 64)
	default:
		// Preserve the standard library's canonical exponent formatting.
		data, _ := json.Marshal(n)
		return append(dst, data...)
	}
}

// QueryPoint is an original member including its optional attributes.
type QueryPoint struct {
	X     float64    `json:"x"`
	Y     float64    `json:"y"`
	Attrs Attributes `json:"attrs,omitempty"`
}

// Observation retains the original timestamp and ordered selection of members.
type Observation struct {
	Labels      labels.Labels `json:"labels"`
	Time        int64         `json:"observation_ms"`
	Type        string        `json:"geometry"`
	CRS         string        `json:"crs"`
	Attrs       Attributes    `json:"attrs,omitempty"`
	Points      []QueryPoint  `json:"points,omitzero"`
	Coordinates *Coordinates  `json:"coordinates,omitempty"`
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
	return q.bind(matchers, maxAgeMS, false)
}

// Only internal, read-only consumers may borrow a single-metric schema
// map. Public Bind always returns an independent selection.
func (q *Query) bind(matchers []*labels.Matcher, maxAgeMS *int64, borrow bool) (map[string]MetricSchema, error) {
	if maxAgeMS != nil && *maxAgeMS < 0 {
		return nil, fmt.Errorf("%w: negative freshness", ErrInvalidArgument)
	}
	var single *labels.Matcher
	metricFilters := 0
	for _, m := range matchers {
		if m.Name != labels.MetricName {
			continue
		}
		metricFilters++
		if m.Type == labels.MatchEqual {
			single = m
			if _, ok := q.schemas[m.Value]; !ok {
				return nil, fmt.Errorf("%w: undeclared Geo metric %q", ErrInvalidArgument, m.Value)
			}
		}
	}
	// An exact metric is already resolved, regardless of the number
	// of declared metrics. Intersections still use the full matcher set.
	if metricFilters == 1 && single != nil {
		s := q.schemas[single.Value]
		if maxAgeMS == nil && s.MaxAge == nil {
			return nil, fmt.Errorf("%w: metric %q needs max_age or geo_tsdb(selector, age)", ErrInvalidArgument, single.Value)
		}
		if borrow && len(q.schemas) == 1 {
			return q.schemas, nil
		}
		if borrow && q.singletons != nil {
			return q.singletons[single.Value], nil
		}
		return map[string]MetricSchema{single.Value: s}, nil
	}
	var chosen map[string]MetricSchema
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
			return nil, fmt.Errorf("%w: metric %q needs max_age or geo_tsdb(selector, age)", ErrInvalidArgument, name)
		}
		if borrow && len(q.schemas) == 1 {
			return q.schemas, nil
		}
		if chosen == nil {
			chosen = make(map[string]MetricSchema)
		}
		chosen[name] = s
	}
	if chosen == nil {
		chosen = make(map[string]MetricSchema)
	}
	return chosen, nil
}

// ReadFiltered prepares and evaluates a geometry selection.
func (q *Query) ReadFiltered(ctx context.Context, matchers []*labels.Matcher, atMS int64, maxAgeMS *int64, predicates []Predicate) (*GeometryResult, error) {
	stage, err := q.PrepareSelection(ctx, matchers, atMS, maxAgeMS, predicates)
	if err != nil {
		return nil, err
	}
	defer stage.Close()
	return stage.Geometry()
}

// ReadProjected prepares and evaluates a numeric projection. A nil field counts
// the matching members of each fresh observation.
func (q *Query) ReadProjected(ctx context.Context, matchers []*labels.Matcher, atMS int64, maxAgeMS *int64, predicates []Predicate, field *string, maxSamples int) ([]Sample, error) {
	stage, err := q.PrepareSelection(ctx, matchers, atMS, maxAgeMS, predicates)
	if err != nil {
		return nil, err
	}
	defer stage.Close()
	return stage.Projected(field, maxSamples)
}

// Measure just the present attributes before allocating any result storage.
// Even a rejected wide projection must not expand the source into a row.
func (g *GeometryResult) materializeAttrs(src attributeView, extra int, borrowed bool) (Attributes, error) {
	n := 0
	src.visit(func(a nativeAttr) {
		extra += 128 + len(a.name) + len(a.text)
		n++
	})
	if err := g.reserve(extra); err != nil || n == 0 {
		return nil, err
	}
	out := make(Attributes, n)
	src.visit(func(a nativeAttr) {
		if borrowed {
			a.name = strings.Clone(a.name)
			a.text = strings.Clone(a.text)
		}
		v := Attribute{IsText: a.isText}
		if a.isText {
			v.Text = a.text
		} else {
			v.Number = math.Float64frombits(a.bits)
		}
		out[a.name] = v
	})
	return out, nil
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

// Keep the rejection path independent of the formatter pool. This also
// avoids formatting an error until the caller needs its message.
type queryLimitError string

func (e queryLimitError) Error() string { return ErrQueryLimit.Error() + ": " + string(e) }
func (queryLimitError) Unwrap() error   { return ErrQueryLimit }

func spend(left *int, n uint64, what string) error {
	if *left < 0 || n > uint64(*left) {
		return queryLimitError(what)
	}
	*left -= int(n)
	return nil
}

// The caller has already checked the metric against the bound schema set.
func matchesBoundSeries(ls labels.Labels, matchers []*labels.Matcher) bool {
	for _, m := range matchers {
		if m.Name != labels.MetricName && !m.Matches(ls.Get(m.Name)) {
			return false
		}
	}
	return true
}
