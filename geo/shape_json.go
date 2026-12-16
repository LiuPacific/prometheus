// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"context"
	"fmt"
	"math"
	"slices"
)

// Coordinates is a read-only columnar line or area. Coordinates returned
// by an iterator borrow its row. A GeometryResult owns its own copy.
type Coordinates struct{ columns *memberColumns }

// Coordinates returns the complete line or area, or false for point data
// and diagnostic rows. Its lifetime is the same as the observation view.
func (v ObservationView) Coordinates() (Coordinates, bool) {
	return Coordinates{v.columns}, v.columns != nil && v.columns.shape != nil
}

// MarshalJSON encodes positions in the nesting specified by the geometry tag.
func (c Coordinates) MarshalJSON() ([]byte, error) {
	if c.columns == nil || c.columns.shape == nil {
		return nil, fmt.Errorf("%w: missing geometry", ErrQuery)
	}
	return c.encode(context.Background(), nil)
}

// Stream to the query's bounded output pages or to encoding/json. A single
// traversal enforces the exact same grouping for both paths. Never insert
// an edge, vertex, ring or closing coordinate during serialization.
func (c Coordinates) encode(ctx context.Context, w *jsonPages) ([]byte, error) {
	m := c.columns
	rings, vertices := m.shape.offsets()
	kind := m.shape.kind
	var dst []byte
	if w != nil {
		if !w.room(8) {
			return nil, w.err
		}
		dst = w.tail.data
	}
	if kind != lineBody {
		dst = append(dst, '[')
	}
	polygon := 0
	for part := range vertices.parts() {
		if part != 0 {
			dst = append(dst, ',')
		}
		if kind == multiPolygonBody && part == rings.at(polygon) {
			dst = append(dst, '[')
		}
		dst = append(dst, '[')
		lo, hi := vertices.at(part), vertices.at(part+1)
		for i := lo; i < hi; i++ {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			// Leave room for the next separators and enclosing brackets.
			if w != nil && cap(dst)-len(dst) < 80 {
				w.tail.data = dst
				if !w.room(80) {
					return nil, w.err
				}
				dst = w.tail.data
			}
			if i != lo {
				dst = append(dst, ',')
			}
			dst = append(dst, '[')
			dst = appendPositionNumber(dst, m.x[i])
			dst = append(dst, ',')
			dst = appendPositionNumber(dst, m.y[i])
			dst = append(dst, ']')
		}
		dst = append(dst, ']')
		if kind == multiPolygonBody && part+1 == rings.at(polygon+1) {
			dst = append(dst, ']')
			polygon++
		}
	}
	if kind != lineBody {
		dst = append(dst, ']')
	}
	if w != nil {
		w.tail.data = dst
	}
	return dst, nil
}

func (g *GeometryResult) ownCoordinates(row *Observation, c Coordinates, borrowed bool) error {
	m := c.columns
	if err := spend(&g.query.left.MaxResults, uint64(m.len()), "geometry vertices"); err != nil {
		return err
	}
	if err := g.reserve(m.resident() + 16); err != nil {
		return err
	}
	if borrowed {
		c.columns = &memberColumns{x: slices.Clone(m.x), y: slices.Clone(m.y), shape: m.shape.clone()}
	}
	row.Points = nil
	row.Coordinates = &c
	return g.finishRow(*row, false)
}

func requirePoints(schemas map[string]MetricSchema) error {
	for name, s := range schemas {
		if schemaKind(s.Geometry) > scanBody {
			return fmt.Errorf("%w: %s is %s, expected Point or MultiPoint", ErrInvalidArgument, name, s.Geometry)
		}
	}
	return nil
}

// Projected grids often use integral metres. Append up to eight decimal
// digits in pairs directly into the final page. Fractions, larger values
// and signed zero use the regular binary64 formatter.
func appendPositionNumber(dst []byte, x float64) []byte {
	if n := uint32(math.Abs(x)); n < 100000000 && float64(n) == math.Abs(x) && (n != 0 || !math.Signbit(x)) {
		if x < 0 {
			dst = append(dst, '-')
		}
		if n < 10000 {
			return appendShortPosition(dst, n)
		}
		dst = appendShortPosition(dst, n/10000)
		hi, lo := n/100%100*2, n%100*2
		return append(dst, positionDigits[hi], positionDigits[hi+1], positionDigits[lo], positionDigits[lo+1])
	}
	return appendJSONNumber(dst, x)
}

const positionDigits = "00010203040506070809101112131415161718192021222324" +
	"25262728293031323334353637383940414243444546474849" +
	"50515253545556575859606162636465666768697071727374" +
	"75767778798081828384858687888990919293949596979899"

func appendShortPosition(dst []byte, n uint32) []byte {
	if n < 10 {
		return append(dst, '0'+byte(n))
	}
	if n >= 1000 {
		i := n / 100 * 2
		dst = append(dst, positionDigits[i], positionDigits[i+1])
	} else if n >= 100 {
		dst = append(dst, '0'+byte(n/100))
	}
	i := n % 100 * 2
	return append(dst, positionDigits[i], positionDigits[i+1])
}
