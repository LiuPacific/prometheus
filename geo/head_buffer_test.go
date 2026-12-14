// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func TestSharedBufferMixedSeriesAndHistoricalWindows(t *testing.T) {
	const (
		hot   = 1024
		late  = 23
		base  = 2 * geoWindowWidth
		point = `{"__name__":"car","station":"A"}`
		scan  = `{"__name__":"scan","station":"A"}`
	)
	for _, mode := range []string{"memory", "wal"} {
		t.Run(mode, func(t *testing.T) {
			opts := testOptions(mode)
			opts.ActiveMaxAge, opts.FlushInterval = time.Hour, time.Hour
			opts.ActiveBufferBytes = 8 << 20
			opts.FrozenHeadBytes = opts.quotaMinimums()[frozenStage]
			opts.Registerer = prometheus.NewRegistry()
			dir := t.TempDir()
			s, err := Open(dir, opts)
			require.NoError(t, err)
			defer s.Close()
			rows := make([]Record, 0, 2*hot+late)
			for i := range hot {
				ts := base + int64(i)
				r := testPoint(point, ts, float64(i))
				if i%3 == 0 {
					r.native.point.attrs = []nativeAttr{{name: "signal", bits: 0}}
					r.native.finishSizes()
				}
				a := nativePoint{x: float64(i), y: 1}
				b := nativePoint{x: -1, y: float64(i), attrs: []nativeAttr{{name: "signal", isText: true, text: "ok"}}}
				o := &nativeObservation{scan: true, columns: testColumns(a, b, a)}
				if i%31 == 0 {
					o.columns = testColumns()
				}
				o.finishSizes()
				rows = append(rows, r, Record{Series: scan, Time: ts, native: o})
			}
			for i := range late {
				rows = append(rows, testPoint(fmt.Sprintf("cold%d", i), base-int64(i+1)*geoWindowWidth, float64(i)))
			}
			require.NoError(t, s.Write(t.Context(), rows))
			before := s.Snapshot()
			require.Equal(t, uint64(len(rows)), before.lsn)
			s.indexMu.RLock()
			count, size, windows, active := s.currentBuffer.rows, s.currentBuffer.bytes, len(s.lateBuffers), s.activeRows
			s.indexMu.RUnlock()
			require.Equal(t, 2*hot, count)
			require.Greater(t, size, 16<<10)
			require.Equal(t, late, windows)
			require.Equal(t, len(rows), active)
			for j, sensor := range []string{point, scan} {
				got, err := before.Range(t.Context(), sensor, base, base+hot-1)
				require.NoError(t, err)
				require.Len(t, got, hot)
				for i, r := range got {
					require.True(t, recordsEqual(rows[2*i+j], r), "sensor %s row %d", sensor, i)
				}
			}
			require.NoError(t, s.Drain(t.Context()))
			stats := s.budget.snapshot()
			require.Zero(t, stats[frozenStage].peak)
			require.Zero(t, stats[activeStage].used())
			require.Zero(t, stats[partStage].used())
			require.NoError(t, s.Close())
			reopened, err := Open(dir, opts)
			require.NoError(t, err)
			defer reopened.Close()
			for i, r := range rows {
				if i < 2*hot && i/2%127 != 0 && i/2 != hot-1 {
					continue
				}
				got, err := reopened.Snapshot().Range(t.Context(), r.Series, r.Time, r.Time)
				require.NoError(t, err)
				require.Len(t, got, 1)
				require.True(t, recordsEqual(r, got[0]), "record %d", i)
			}
		})
	}
}

func TestSharedBufferSealTriggers(t *testing.T) {
	for _, trigger := range []string{"capacity", "age", "window", "pressure", "drain", "close"} {
		t.Run(trigger, func(t *testing.T) {
			opts := testOptions("memory")
			opts.ActiveMaxAge, opts.FlushInterval = time.Hour, time.Hour
			registry := prometheus.NewRegistry()
			opts.Registerer = registry
			switch trigger {
			case "age":
				opts.ActiveMaxAge = 15 * time.Millisecond
			case "capacity":
				opts.ActiveBufferBytes = 1
			case "pressure":
				opts.ActiveHeadBytes, opts.ActiveBufferBytes = 4096, 4096
			}
			s, err := Open(t.TempDir(), opts)
			require.NoError(t, err)
			defer s.Close()
			appendAt := func(ts int64) {
				t.Helper()
				require.NoError(t, s.Write(t.Context(), []Record{testPoint("sensor", ts, 0)}))
			}
			appendAt(1)
			switch trigger {
			case "window":
				appendAt(geoWindowWidth)
			case "pressure":
				// Independent backfill windows fit individually. Their sum
				// exhausts A before any one buffer reaches its capacity.
				for i := range 12 {
					appendAt(-int64(i+1) * geoWindowWidth)
				}
			case "drain":
				require.NoError(t, s.Drain(t.Context()))
			case "close":
				// The child registry is unregistered on Close.
				registry = s.metrics.registry
				require.NoError(t, s.Close())
			case "age":
				require.Eventually(t, func() bool {
					s.indexMu.RLock()
					defer s.indexMu.RUnlock()
					return s.currentBuffer.rows == 0
				}, 3*time.Second, time.Millisecond)
			}
			h := geoMetric(t, registry, "freeze_observations", "reason", trigger).GetHistogram()
			require.Positive(t, h.GetSampleCount())
			require.Equal(t, float64(h.GetSampleCount()), h.GetSampleSum())
			require.Positive(t, geoMetric(t, registry, "freeze_bytes", "reason", trigger).GetHistogram().GetSampleSum())
		})
	}
}

// A timer with nothing to freeze must complete even with a held reader.
func TestFreshHeadTickDoesNotWaitForReaders(t *testing.T) {
	now := time.Now()
	for _, first := range []*headPage{nil, {born: now}} {
		s := &Store{}
		if first != nil {
			s.active.add(first)
		}
		s.indexMu.RLock()
		done := make(chan struct{})
		go func() {
			s.freezeThrough(now.Add(-time.Second))
			close(done)
		}()
		select {
		case <-done:
			s.indexMu.RUnlock()
		case <-time.After(2 * time.Second):
			s.indexMu.RUnlock()
			<-done
			t.Fatal("timer waited for the index without an expired buffer")
		}
		require.Same(t, first, s.active.first)
	}
}

// A new series has no visible identity while its group is being prepared.
// Duplicates do not consume a position. Every published row must refer to
// exactly one persistent series descriptor across page and group boundaries.
func TestSharedSeriesIndexSurvivesPartInstallation(t *testing.T) {
	for _, mode := range []string{"wal", "memory"} {
		t.Run(mode, func(t *testing.T) {
			o := testOptions(mode)
			o.ActiveBufferBytes = 8 << 20
			o.ActiveMaxAge, o.FlushInterval = time.Hour, time.Hour
			s, err := Open(t.TempDir(), o)
			require.NoError(t, err)
			defer s.Close()
			const count = 3*locationRows + 5
			const hot = "existing"
			before := s.Snapshot()
			seed := testPoint(hot, 0, 0)
			require.NoError(t, s.Write(t.Context(), []Record{seed}))
			rows := make([]Record, 0, 3*count)
			accepted := []Record{seed}
			for i := range count {
				a := testPoint(hot, int64(i+1), float64(i))
				b := testPoint(fmt.Sprintf("new-series-%04d", count-i), int64(i), float64(i))
				// The known key alternates with unknown keys. Its duplicate
				// must be skipped when binding each successive index page.
				rows = append(rows, a, a, b)
				accepted = append(accepted, a, b)
			}
			require.NoError(t, s.Write(t.Context(), rows))
			published := s.Snapshot()
			require.EqualValues(t, len(accepted), published.lsn)
			identities := make([]*seriesIndex, len(accepted))
			func() {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				require.Len(t, s.summaries, count+1)
				seen := 0
				for page := s.currentBuffer.first; page != nil; page = page.nextBuffer {
					for j := range page.rows {
						v := &page.rows[j].value
						want := accepted[seen]
						require.EqualValues(t, seen+1, v.sequence)
						require.Equal(t, want.Time, v.time)
						require.Equal(t, want.Series, v.index.name)
						require.Same(t, &s.summaries[want.Series].seriesIndex, v.index)
						require.True(t, recordsEqual(want, v.borrowed()))
						identities[seen] = v.index
						seen++
					}
				}
				require.Equal(t, len(accepted), seen)
			}()
			current := testPoint(hot, geoWindowWidth, 1)
			require.NoError(t, s.Write(t.Context(), []Record{current}))
			require.Eventually(t, func() bool {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				n := 0
				for _, state := range s.parts {
					n += state.part.count()
				}
				return n == len(accepted)
			}, 3*time.Second, time.Millisecond)
			func() {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				for _, state := range s.parts {
					require.Zero(t, state.part.localIndexBytes)
					for i := range state.part.rows {
						v := &state.part.rows[i]
						require.Same(t, identities[v.sequence-1], v.index)
						if v.index.name != hot {
							require.Nil(t, v.index.head)
						}
					}
				}
				latest := s.summaries[hot].head
				require.Same(t, identities[0], latest.value.index)
				require.Nil(t, latest.older)
				require.Equal(t, current.Time, latest.value.time)
			}()
			require.NoError(t, s.Drain(t.Context()))
			func() {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				for _, index := range identities {
					require.Nil(t, index.head)
				}
			}()
			for _, test := range []struct {
				snap View
				want int
			}{{before, 0}, {published, count + 1}, {s.Snapshot(), count + 2}} {
				got, err := test.snap.Range(t.Context(), hot, 0, geoWindowWidth)
				require.NoError(t, err)
				require.Len(t, got, test.want)
			}
		})
	}
}
