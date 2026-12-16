// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/model/labels"
)

func TestSelectivePostingsSnapshotsAndEviction(t *testing.T) {
	opts := testOptions("memory")
	opts.ActiveMaxAge, opts.FlushInterval = time.Hour, time.Hour
	s, err := Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer s.Close()
	row := func(k int) Record {
		return testPoint(fmt.Sprintf(`{"__name__":"car","sensor":"s%d"}`, k), 10, float64(k))
	}
	rows := make([]Record, 256)
	for i := range rows {
		rows[i] = row(i)
	}
	require.NoError(t, s.Write(t.Context(), rows))
	view := s.Snapshot()
	read := func(v View, matcher *labels.Matcher, limit int) []string {
		t.Helper()
		lim := DefaultQueryLimits()
		if limit > 0 {
			lim.MaxBytes = limit
		}
		q := NewQuery(v, map[string]MetricSchema{"car": {Geometry: "point"}}, lim)
		age := int64(20)
		match := append(metricMatchers("car"), matcher)
		result, err := q.ReadFiltered(t.Context(), match, 10, &age, nil)
		require.NoError(t, err)
		defer result.Release()
		sensors := make([]string, 0, len(result.Observations))
		for _, value := range result.Observations {
			sensors = append(sensors, value.Labels.Get("sensor"))
		}
		return sensors
	}
	query := func(v View, id, want, limit int) {
		t.Helper()
		key := fmt.Sprintf("s%d", id)
		got := read(v, labels.MustNewMatcher(labels.MatchEqual, "sensor", key), limit)
		require.Len(t, got, want)
		if want > 0 {
			require.Equal(t, key, got[0])
		}
	}
	before := s.budget.snapshot()[metadataStage].used()
	query(view, 21, 1, 0)
	require.Positive(t, s.postings.bytes)
	require.Equal(t, before+s.postings.bytes, s.budget.snapshot()[metadataStage].used())
	// The full dictionary exceeds the second query's budget.
	query(view, 21, 1, 4096)
	// Select two real keys in the same chain to exercise hash collisions.
	buckets := map[int]string{}
	var left, right string
	for i := range rows {
		key := fmt.Sprintf("s%d", i)
		b := int(s.postings.hash(key) >> 32)
		if other := buckets[b]; other != "" {
			left, right = other, key
			break
		}
		buckets[b] = key
	}
	require.NotEmpty(t, left)
	set := labels.MustNewMatcher(labels.MatchRegexp, "sensor", left+"|"+right+"|"+left)
	require.ElementsMatch(t, []string{left, right}, read(view, set, 4096))
	require.Len(t, read(view, labels.MustNewMatcher(labels.MatchNotRegexp, "sensor", "s2|s3"), 0), 254)
	require.Len(t, read(view, labels.MustNewMatcher(labels.MatchRegexp, "sensor", "(?i)S[1-3]"), 0), 3)
	require.Len(t, read(view, labels.MustNewMatcher(labels.MatchRegexp, "sensor", "^s.+"), 0), 256)
	require.NoError(t, s.Write(t.Context(), []Record{row(300)}))
	query(view, 300, 0, 0)
	query(s.Snapshot(), 300, 1, 0)
	query(view, 300, 0, 4096)
	later := labels.MustNewMatcher(labels.MatchRegexp, "sensor", "s300|s9")
	require.Equal(t, []string{"s9"}, read(view, later, 4096))
	require.ElementsMatch(t, []string{"s9", "s300"}, read(s.Snapshot(), later, 4096))
	query(view, 21, 1, 4096)
	used := s.budget.snapshot()[metadataStage].used()
	cost := s.postings.bytes
	s.postings.clear(s.budget)
	require.Equal(t, used-cost, s.budget.snapshot()[metadataStage].used())
	query(s.Snapshot(), 300, 1, 0)
}

func TestPostingsOverflowPageQuota(t *testing.T) {
	opts := testOptions("memory")
	s := &Store{opts: opts, budget: newLedger(opts), summaries: map[string]*seriesSummary{}}
	// Force a single chain across a page boundary, independent of the hash.
	for i := range 1026 {
		name := fmt.Sprintf("s%d", i)
		ls := labels.FromStrings("zone", "west", "sensor", name)
		ss := &seriesSummary{seriesIndex: seriesIndex{id: uint64(i + 1), name: name}}
		ss.parsedLabels.Store(&ls)
		s.summaries[name] = ss
	}
	s.last = uint64(len(s.summaries))
	before := s.budget.snapshot()[metadataStage].used()
	read := func(v View, zone string, n int) {
		t.Helper()
		seen := make(map[string]bool)
		require.NoError(t, v.visitPostingKeys(t.Context(), "zone", []string{zone}, func(name string, _ *seriesSummary) error {
			require.False(t, seen[name])
			seen[name] = true
			return nil
		}))
		require.Len(t, seen, n)
	}
	read(s.Snapshot(), "west", 1026)
	charge := s.postings.bytes
	require.Positive(t, charge)
	require.NotNil(t, s.postings.links[1])
	require.Equal(t, before+charge, s.budget.snapshot()[metadataStage].used())
	read(s.Snapshot(), "east", 0)
	read(View{s: s, lsn: 789}, "west", 789)
	read(s.Snapshot(), "west", 1026)
	s.postings.clear(s.budget)
	// The final overflow page cannot fit. No partial table may survive.
	s.opts.MetadataBytes = 16 * (charge - 1)
	read(s.Snapshot(), "west", 1026)
	require.Nil(t, s.postings.heads)
	require.Nil(t, s.postings.links)
	require.Zero(t, s.postings.count)
	require.Equal(t, before, s.budget.snapshot()[metadataStage].used())
}

func TestCatalogTimeBoundsAndDrainedQueues(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			o := testOptions(mode)
			o.Registerer = prometheus.NewRegistry()
			o.FlushBatchRows = 1
			s, err := Open(dir, o)
			require.NoError(t, err)
			defer s.Close()
			values := []int64{math.MinInt64, -geoWindowWidth - 1, -geoWindowWidth, -1, 0, geoWindowWidth - 1, geoWindowWidth, math.MaxInt64}
			rows := make([]Record, len(values))
			for i, ts := range values {
				rows[i] = testPoint("s", ts, float64(i))
			}
			require.NoError(t, s.Write(t.Context(), rows))
			require.NoError(t, s.Drain(t.Context()))
			for _, name := range []string{"write_queue", "active", "frozen", "wal_sync", "publication", "memory_parts", "flush"} {
				require.Zero(t, testutil.ToFloat64(s.metrics.queue.WithLabelValues(name)), name)
				require.Zero(t, testutil.ToFloat64(s.metrics.age.WithLabelValues(name)), name)
			}
			require.Zero(t, testutil.ToFloat64(s.metrics.walOldest))
			require.NoError(t, s.Close())
			restored, err := Open(dir, o)
			require.NoError(t, err)
			defer restored.Close()
			for i, ts := range values {
				checks := 0
				best, err := restored.storage.latestBetween(t.Context(), "s", math.MinInt64, ts, uint64(len(values)), func() error { checks++; return nil }, nil)
				require.NoError(t, err)
				require.Equal(t, uint64(i+1), best.lsn)
				require.Equal(t, ts, best.time)
				require.Equal(t, 1, checks, "older windows cost no inspections")
				if i > 0 {
					// Hide the exact key and search across a window gap.
					checks = 0
					best, err = restored.storage.latestBetween(t.Context(), "s", values[i-1], ts, uint64(i), func() error { checks++; return nil }, nil)
					require.NoError(t, err)
					require.Equal(t, uint64(i), best.lsn)
					require.Equal(t, values[i-1], best.time)
					require.LessOrEqual(t, checks, 2)
				}
				got, err := restored.storage.sealedRange(t.Context(), "s", ts, ts, uint64(len(values)))
				require.NoError(t, err)
				require.Equal(t, []uint64{uint64(i + 1)}, got)
			}
		})
	}
}
