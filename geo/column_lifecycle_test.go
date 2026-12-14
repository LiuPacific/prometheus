// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

func TestColumnSparseIntersectionAndBudget(t *testing.T) {
	const length = 1026
	opts := DefaultStoreOptions()
	cfg, _ := v2Fixture()
	cfg.Metrics["weather_scan"] = MetricSchema{Geometry: "multipoint", PointAttributes: map[string]string{"temperature": "float64", "note": "string"}}
	b := &v2.Batch{
		Metric: "weather_scan", Geometry: v2.Geometry_MULTIPOINT, Count: 1, SeriesCount: 1,
		Labels: []*v2.Column{v2.Strings("id", []string{"A"})}, Series: []uint32{0}, TimestampMs: proto.Int64(0),
		X: make([]float64, length), Y: make([]float64, length), Offsets: []uint32{0, length},
	}
	positions := make([]uint32, 0, length/2)
	for i := range length {
		b.X[i] = float64(i)
		if i%2 == 0 {
			positions = append(positions, uint32(i))
		}
	}
	b.PointAttrs = []*v2.Column{
		v2.Numbers("temperature", make([]float64, len(positions))).At(length, positions),
		v2.Strings("note", []string{"a", "", "", ""}).At(length, []uint32{0, 255, 512, 1024}),
	}
	dir := t.TempDir()
	for _, source := range []string{"head", "disk"} {
		t.Run(source, func(t *testing.T) {
			s, err := Open(dir, opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			if source == "head" {
				postV2(t, h, &v2.Request{Batches: []*v2.Batch{b}}, 204)
			}
			filters := []Predicate{{Op: "geo_attr_eq", Field: "note", Text: ""}, {Op: "geo_attr_ge", Field: "temperature", Number: 0}}
			for j := range 2 {
				if j == 1 {
					slices.Reverse(filters)
				}
				cost := 2*length + 3
				if j == 1 {
					cost = 2*length + len(positions)
				}
				for _, budget := range []int{cost - 1, cost} {
					limits := DefaultQueryLimits()
					limits.MaxMembers = budget
					q := NewQuery(s.Snapshot(), cfg.Metrics, limits)
					stage, err := q.PrepareSelection(t.Context(), metricMatchers("weather_scan"), 0, proto.Int64(100), filters)
					require.NoError(t, err)
					values, err := stage.Projected(nil, 10)
					if budget == cost-1 {
						require.ErrorIs(t, err, ErrQueryLimit)
					} else {
						require.NoError(t, err)
						require.Len(t, values, 1)
						require.Equal(t, 2., values[0].Value)
						require.Zero(t, q.left.MaxMembers)
						q.ReleaseSamples(values)
					}
					require.Equal(t, limits.MaxBytes, q.memoryLeft)
				}
			}
		})
	}
}

func FuzzColumnPage(f *testing.F) {
	page, err := encodeDiskColumns(nil, diskHeaderRows(maxDiskPageRows))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(page)
	rows := []Record{memoryPartTestPoint(1), {Time: -1, SeriesID: 2, native: &nativeObservation{scan: true, columns: testColumns(nativePoint{x: 5, y: 2}, nativePoint{})}}, {Time: 12, SeriesID: 3, native: &nativeObservation{}}}
	for _, encode := range []func([]byte, []Record) ([]byte, error){encodeColumnRows, encodeDiskColumns} {
		b, err := encode(nil, rows)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
		f.Add(b[:len(b)-1])
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<20 {
			return
		}
		rows, err := decodeColumnRows(data)
		checkValidationResult(t, data, rows, err)
		if err != nil {
			return
		}
		for i, want := range rows {
			one, err := decodeColumnRow(data, i, nil)
			require.NoError(t, err)
			require.Equal(t, want.Time, one.Time)
			require.Equal(t, want.SeriesID, one.SeriesID)
			require.Equal(t, want.CRS, one.CRS)
			require.True(t, recordsEqual(want, one))
		}
	})
}

func TestColumnResultReservation(t *testing.T) {
	v := attributeView{columns: make([]memoryAttributeColumn, 4096)}
	for j := range v.columns {
		v.columns[j] = memoryAttributeColumn{name: "n", numbers: []uint64{0}, positions: []uint32{1}}
	}
	l := DefaultQueryLimits()
	l.MaxBytes = 96 << 10
	q := NewQuery(View{}, nil, l)
	g := q.geometry(nil, nil)
	// All fields are absent on the first member.
	a, err := g.materializeAttrs(v, 64, true)
	require.NoError(t, err)
	require.Nil(t, a)
	require.Equal(t, 64, g.held)
	v.slot = 1
	// The error itself has a bounded cost, independent of the row width.
	check := func() {
		a, err = g.materializeAttrs(v, 64, true)
	}
	wide := testing.AllocsPerRun(5, check)
	require.ErrorIs(t, err, ErrQueryLimit)
	require.Nil(t, a)
	require.Equal(t, 64, g.held)
	g.Release()
	require.Equal(t, l.MaxBytes, q.memoryLeft)
	l.MaxBytes = 1
	q = NewQuery(View{}, nil, l)
	g = q.geometry(nil, nil)
	v.columns = v.columns[:1]
	small := testing.AllocsPerRun(5, check)
	require.ErrorIs(t, err, ErrQueryLimit)
	require.LessOrEqual(t, wide, small+2)
	g.Release()
}

// Crash the current writer and block format with the same mixed v2 packet.
// A retry also checks every sparse position, value and observation identity.
func TestColumnStoreCrashBoundaries(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.FlushInterval = time.Hour
	cfg, packet := v2Fixture()
	if dir := os.Getenv("GEO_COLUMN_CRASH_DIR"); dir != "" {
		step := os.Getenv("GEO_COLUMN_CRASH_STEP")
		s, err := Open(dir, opts)
		require.NoError(t, err)
		h, err := NewReceiver(s, cfg)
		require.NoError(t, err)
		crash := func(where string) {
			if step == where {
				os.Exit(73)
			}
		}
		s.pipeline.beforeSync = func(uint64) error {
			crash("before-sync")
			return nil
		}
		s.storage.afterSealStep = crash
		postV2(t, h, packet, 204)
		crash("after-ack")
		require.NoError(t, s.Close())
		t.Fatal("crash boundary not reached")
	}
	for _, step := range []string{"before-sync", "after-ack", "block-synced", "block-renamed", "manifest-synced"} {
		t.Run(step, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestColumnStoreCrashBoundaries$")
			cmd.Env = append(os.Environ(), "GEO_COLUMN_CRASH_DIR="+dir, "GEO_COLUMN_CRASH_STEP="+step)
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "%s", out)
			require.Equal(t, 73, exit.ExitCode(), "%s", out)
			s, err := Open(dir, opts)
			require.NoError(t, err)
			defer func() { require.NoError(t, s.Close()) }()
			n := s.Snapshot().lsn
			if step == "before-sync" {
				require.Contains(t, []uint64{0, 4}, n)
			} else {
				require.EqualValues(t, 4, n)
			}
			h, err := NewReceiver(s, cfg)
			require.NoError(t, err)
			postV2(t, h, packet, 204)
			require.EqualValues(t, 4, s.Snapshot().lsn)
			changed := proto.CloneOf(packet)
			changed.Batches[0].PointAttrs[0] = v2.Numbers("temperature", []float64{25.3, 0, 0}).At(5, []uint32{0, 1, 2})
			postV2(t, h, changed, 400)
			require.EqualValues(t, 4, s.Snapshot().lsn)
		})
	}
}
