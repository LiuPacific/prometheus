// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package geotest builds v2 column batches for integration tests. Every
// observation is a separate batch so a fixture can mix schemas and shapes.
package geotest

import (
	"bytes"
	"errors"
	"maps"
	"net/http"
	"slices"

	"github.com/golang/snappy"
	"google.golang.org/protobuf/proto"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

type (
	Request struct{ Series []*Series }
	Series  struct {
		Labels       map[string]string
		Observations []*Observation
	}
	Observation struct {
		TimestampMs *int64
		Attrs       map[string]*Attribute
		Geometry    any
	}
	Point struct {
		X, Y  *float64
		Attrs map[string]*Attribute
	}
	MultiPoint    struct{ Points []*Point }
	PointGeometry struct{ Point *Point }
	ScanGeometry  struct{ Multipoint *MultiPoint }
	Attribute     struct{ Value any }
	NumberValue   struct{ Number float64 }
	TextValue     struct{ Text string }
)

func (a *Attribute) GetValue() any {
	if a == nil {
		return nil
	}
	return a.Value
}

func (a *Attribute) GetText() string {
	if t, ok := a.GetValue().(*TextValue); ok {
		return t.Text
	}
	return ""
}

func (a *Attribute) GetNumber() float64 {
	if n, ok := a.GetValue().(*NumberValue); ok {
		return n.Number
	}
	return 0
}

func (o *Observation) GetTimestampMs() int64 {
	if o.TimestampMs == nil {
		return 0
	}
	return *o.TimestampMs
}

func (o *Observation) GetPoint() *Point {
	if g, ok := o.Geometry.(*PointGeometry); ok {
		return g.Point
	}
	return nil
}

func (o *Observation) GetMultipoint() *MultiPoint {
	if g, ok := o.Geometry.(*ScanGeometry); ok {
		return g.Multipoint
	}
	return nil
}

func Clone(o *Observation) *Observation {
	v := *o
	v.Attrs = maps.Clone(o.Attrs)
	if o.TimestampMs != nil {
		v.TimestampMs = proto.Int64(*o.TimestampMs)
	}
	clonePoint := func(p *Point) *Point {
		return &Point{X: proto.Float64(*p.X), Y: proto.Float64(*p.Y), Attrs: maps.Clone(p.Attrs)}
	}
	if m := o.GetMultipoint(); m != nil {
		scan := new(MultiPoint)
		for _, p := range m.Points {
			scan.Points = append(scan.Points, clonePoint(p))
		}
		v.Geometry = &ScanGeometry{scan}
	} else if p := o.GetPoint(); p != nil {
		v.Geometry = &PointGeometry{clonePoint(p)}
	}
	return &v
}

func columns(rows []map[string]*Attribute) []*v2.Column {
	fields := map[string][]uint32{}
	for i, row := range rows {
		for k := range row {
			fields[k] = append(fields[k], uint32(i))
		}
	}
	var result []*v2.Column
	for _, k := range slices.Sorted(maps.Keys(fields)) {
		positions := fields[k]
		var nums []float64
		var texts []string
		for _, i := range positions {
			switch v := rows[i][k].GetValue().(type) {
			case *TextValue:
				texts = append(texts, v.Text)
			case *NumberValue:
				nums = append(nums, v.Number)
			}
		}
		col := v2.Numbers(k, nums)
		if len(texts) > 0 {
			col = v2.Strings(k, texts)
		}
		result = append(result, col.At(len(rows), positions))
	}
	return result
}

func Batch(labels map[string]string, o *Observation) *v2.Batch {
	b := &v2.Batch{Metric: labels["__name__"], Count: 1, SeriesCount: 1, Series: []uint32{0}, TimestampMs: o.TimestampMs}
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		if k != "__name__" {
			b.Labels = append(b.Labels, v2.Strings(k, []string{labels[k]}))
		}
	}
	b.ObsAttrs = columns([]map[string]*Attribute{o.Attrs})
	var points []*Point
	if p := o.GetPoint(); p != nil {
		b.Geometry = v2.Geometry_POINT
		points = []*Point{p}
	} else if scan := o.GetMultipoint(); scan != nil {
		b.Geometry = v2.Geometry_MULTIPOINT
		points = scan.Points
		b.Offsets = []uint32{0, uint32(len(points))}
	}
	attrs := make([]map[string]*Attribute, len(points))
	for i, p := range points {
		if p.X != nil {
			b.X = append(b.X, *p.X)
		}
		if p.Y != nil {
			b.Y = append(b.Y, *p.Y)
		}
		attrs[i] = p.Attrs
	}
	b.PointAttrs = columns(attrs)
	return b
}

func Marshal(r *Request) ([]byte, error) {
	msg := &v2.Request{}
	for _, s := range r.Series {
		for _, o := range s.Observations {
			msg.Batches = append(msg.Batches, Batch(s.Labels, o))
		}
	}
	return proto.Marshal(msg)
}

// HTTPRequest constructs the normal receiver request for a typed column batch.
func HTTPRequest(raw []byte) (*http.Request, error) {
	if len(raw) == 0 {
		return nil, errors.New("empty Geo fixture")
	}
	req, err := http.NewRequest(http.MethodPost, "/api/geo/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", v2.ContentType)
	req.Header.Set("Content-Encoding", "snappy")
	return req, nil
}

func CloneSeries(s *Series) *Series {
	result := &Series{Labels: maps.Clone(s.Labels)}
	for _, o := range s.Observations {
		result.Observations = append(result.Observations, Clone(o))
	}
	return result
}
