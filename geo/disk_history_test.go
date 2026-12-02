// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

type coldBodyGate struct {
	logBackend
	entered, resume chan struct{}
	once            sync.Once
}

func (g *coldBodyGate) equalColdRecord(n uint64, r Record, budget int) (bool, error) {
	g.once.Do(func() { close(g.entered); <-g.resume })
	return g.logBackend.equalColdRecord(n, r, budget)
}

func TestColdLargeScanChecksEachWaitingBody(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.Durability = "memory"
	opts.HeadBytes, opts.GroupBytes = 128<<10, 4096
	opts.Registerer = prometheus.NewRegistry()
	dir := t.TempDir()
	s, err := Open(dir, opts)
	require.NoError(t, err)
	points := make([]nativePoint, scanPageMembers+3)
	points[0].attrs = []nativeAttr{{name: "note", isText: true, text: strings.Repeat("s", 64<<10)}}
	points[1].attrs = []nativeAttr{{name: "n", bits: 0x7ff8000000001234}}
	for i := range points {
		points[i].x = float64(i)
	}
	row := Record{Series: "scan", Time: -2, CRS: "A", native: &nativeObservation{scan: true, members: points}}
	row.native.finishSizes()
	require.NoError(t, s.Write(t.Context(), []Record{row}))
	require.NoError(t, s.Close())
	s, err = Open(dir, opts)
	require.NoError(t, err)
	gate := &coldBodyGate{logBackend: s.log, entered: make(chan struct{}), resume: make(chan struct{})}
	s.log = gate
	release := sync.OnceFunc(func() { close(gate.resume) })
	defer func() { release(); require.NoError(t, s.Close()) }()
	async := func(r Record) <-chan error {
		out := make(chan error, 1)
		go func() { out <- s.Write(t.Context(), []Record{r}) }()
		return out
	}
	first := async(row)
	select {
	case <-gate.entered:
	case <-time.After(4 * time.Second):
		t.Fatal("cold scan comparison was not scheduled")
	}
	require.EqualValues(t, opts.HeadBytes/64, testutil.ToFloat64(s.metrics.historyScratch))
	want := row
	want.Body, err = recordBody(row)
	require.NoError(t, err)
	want.native = nil
	require.Greater(t, len(want.Body), 10*s.history.scratchBytes)
	changed := want
	changed.Body = bytes.Clone(want.Body)
	changed.Body[len(changed.Body)-1] ^= 1
	noncanonical := want
	noncanonical.Body = append(bytes.Clone(want.Body), 0x78, 0x01)
	raw, conflict, unknown := async(want), async(changed), async(noncanonical)
	other := Record{Series: "unrelated", Time: 1, Body: []byte("independent")}
	select {
	case err := <-async(other):
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("ordered write blocked on a cold scan")
	}
	release()
	require.NoError(t, <-first)
	require.NoError(t, <-raw)
	require.ErrorIs(t, <-conflict, ErrConflict)
	require.ErrorIs(t, <-unknown, ErrConflict)
	require.Zero(t, testutil.ToFloat64(s.metrics.historyScratch))
	require.Zero(t, testutil.ToFloat64(s.metrics.historySpill))
	require.LessOrEqual(t, testutil.ToFloat64(s.metrics.highWater), float64(opts.HeadBytes))
	files, err := filepath.Glob(filepath.Join(dir, "blocks", ".build-*", "row-*"))
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestHistoryPageSpillAndCleanup(t *testing.T) {
	data := bytes.Repeat([]byte{37}, 17*scanPageMembers)
	packed := snappy.Encode(nil, data)
	root := t.TempDir()
	s := historyScratch{limit: 4, root: root, metrics: newStoreMetrics()}
	failure := errors.New("comparison stopped")
	ok, err := s.comparePage(packed, scanPageMembers, func(page []byte) (bool, error) {
		require.EqualValues(t, len(data), testutil.ToFloat64(s.metrics.historySpill))
		require.Empty(t, s.heap)
		require.True(t, bytes.Equal(data, page))
		return false, failure
	})
	require.False(t, ok)
	require.ErrorIs(t, err, failure)
	require.Zero(t, testutil.ToFloat64(s.metrics.historySpill))
	s.close()
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestColdCanonicalWireComparison(t *testing.T) {
	for i, r := range storageRecords(t) {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			o, err := nativeFromBody(r.Body)
			require.NoError(t, err)
			row := Record{Time: r.Time, native: o}
			require.True(t, recordMatchesWire(row, r.Body))
			// Non-minimal timestamp, trailing wire field and a mutated final
			// byte all differ from the immutable canonical observation.
			for _, different := range [][]byte{append([]byte{0x08, r.Body[1] | 0x80, 0}, r.Body[2:]...), append(bytes.Clone(r.Body), 0x78, 1)} {
				require.False(t, recordMatchesWire(row, different))
			}
		})
	}
	p := nativePoint{x: 1, y: 2, attrs: []nativeAttr{{name: "nan", bits: math.Float64bits(math.NaN()) + 1}, {name: "x", text: "", isText: true}}}
	row := Record{Time: -1, native: &nativeObservation{point: p, attrs: []nativeAttr{{name: "string", isText: true, text: "value"}}}}
	wire, err := recordBody(row)
	require.NoError(t, err)
	require.True(t, recordMatchesWire(row, wire))
	wire[len(wire)-1] ^= 1
	require.False(t, recordMatchesWire(row, wire))
}
