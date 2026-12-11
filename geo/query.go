// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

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

func materializedAttrBytes(attrs []nativeAttr) int {
	n := 0
	for _, a := range attrs {
		n += 128 + len(a.name) + len(a.text)
	}
	return n
}

func materializeAttrs(src []nativeAttr) Attributes {
	if len(src) == 0 {
		return nil
	}
	out := make(Attributes, len(src))
	for _, a := range src {
		v := new(writepb.Attribute)
		if a.isText {
			v.Value = &writepb.Attribute_Text{Text: strings.Clone(a.text)}
		} else {
			v.Value = &writepb.Attribute_Number{Number: math.Float64frombits(a.bits)}
		}
		out[strings.Clone(a.name)] = v
	}
	return out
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
