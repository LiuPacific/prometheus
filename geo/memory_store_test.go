// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func memoryStoreTestRows(t *testing.T, scan bool, count int) []Record {
	t.Helper()
	seed := storageRecords(t)[0]
	rows := make([]Record, count)
	for i := range rows {
		o, err := nativeFromBody(seed.Body)
		require.NoError(t, err)
		o.point.x = float64(i % 179)
		if scan {
			o.scan = true
			if i%5 != 0 {
				// Preserve the duplicate member and its position in a complete scan.
				o.members = []nativePoint{o.point, {x: -1, y: 4}, o.point}
			}
			o.point = nativePoint{}
		}
		o.finishSizes()
		rows[i] = Record{Series: seed.Series, Time: int64(100 + i), CRS: seed.CRS, native: o}
	}
	return rows
}

func TestMemoryStorePartsRemainQueryableAcrossMergeAndFlush(t *testing.T) {
	for _, mode := range []string{"memory", "wal"} {
		for _, scan := range []bool{false, true} {
			name := "point"
			if scan {
				name = "scan"
			}
			t.Run(mode+"/"+name, func(t *testing.T) {
				opts := DefaultStoreOptions()
				opts.Durability = mode
				opts.GroupWait = 0
				opts.FlushInterval = time.Hour
				opts.Registerer = prometheus.NewRegistry()
				dir := t.TempDir()
				s, err := Open(dir, opts)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, s.Close()) })
				rows := memoryStoreTestRows(t, scan, 8*headChunkRows)
				check := func(view View, expected int) {
					t.Helper()
					got, err := view.Range(t.Context(), rows[0].Series, math.MinInt64, math.MaxInt64)
					require.NoError(t, err)
					require.Len(t, got, expected)
					for i, r := range got {
						body, err := recordBody(rows[i])
						require.NoError(t, err)
						require.Equal(t, rows[i].Time, r.Time)
						require.Equal(t, uint64(1), r.SeriesID)
						require.Equal(t, rows[i].CRS, r.CRS)
						require.Equal(t, body, r.Body)
					}
				}
				require.NoError(t, s.Write(t.Context(), rows[:headChunkRows]))
				old := s.Snapshot()
				var first *memoryPartState
				require.Eventually(t, func() bool {
					s.indexMu.RLock()
					defer s.indexMu.RUnlock()
					for _, p := range s.parts {
						if _, ok := p.part.findLSN(1); ok {
							first = p
							return true
						}
					}
					return false
				}, 5*time.Second, time.Millisecond)
				pinned, release, ok := s.pinResident(1)
				require.True(t, ok)
				t.Cleanup(func() {
					if release != nil {
						release()
					}
				})
				locked := func(check func()) {
					s.indexMu.RLock()
					defer s.indexMu.RUnlock()
					check()
				}
				locked(func() { require.Equal(t, 1, first.readers) })
				check(old, headChunkRows)
				// Publish several distinct parts so the normal multiway merge can
				// replace the pinned generation while writes are still arriving.
				for end := 2 * headChunkRows; end <= len(rows); end += headChunkRows {
					require.NoError(t, s.Write(t.Context(), rows[end-headChunkRows:end]))
					require.Eventually(t, func() bool {
						s.indexMu.RLock()
						defer s.indexMu.RUnlock()
						for _, p := range s.parts {
							if _, ok := p.part.findLSN(uint64(end)); ok {
								return true
							}
						}
						return false
					}, 5*time.Second, time.Millisecond)
				}
				require.Eventually(t, func() bool {
					s.indexMu.RLock()
					defer s.indexMu.RUnlock()
					return !first.owned
				}, 5*time.Second, time.Millisecond)
				locked(func() {
					require.Equal(t, retiredPartCharge(first.part), s.partRetiredBytes)
					for _, page := range first.part.pages {
						require.GreaterOrEqual(t, s.pageOwners[page], 2, "the old reader and merged part share the page")
					}
				})
				check(old, headChunkRows)
				check(s.Snapshot(), len(rows))
				require.NoError(t, s.Write(t.Context(), rows))
				require.Equal(t, uint64(len(rows)), s.Snapshot().lsn)
				// Use a nonempty scan when modifying geometry for the conflict.
				conflict := rows[1]
				body, err := recordBody(conflict)
				require.NoError(t, err)
				conflict.native, err = nativeFromBody(body)
				require.NoError(t, err)
				if scan {
					conflict.native.members[0].x = -2
				} else {
					conflict.native.point.x = -2
				}
				require.ErrorIs(t, s.Write(t.Context(), []Record{conflict}), ErrConflict)
				check(old, headChunkRows)
				check(s.Snapshot(), len(rows))

				// Close is a deterministic barrier for asynchronous flush publication.
				// The query holds the old generation throughout the flush and close.
				require.NoError(t, s.Close())
				gotBody, err := recordBody(pinned)
				require.NoError(t, err)
				wantBody, err := recordBody(rows[0])
				require.NoError(t, err)
				require.Equal(t, wantBody, gotBody)
				locked(func() {
					require.Equal(t, int64(first.part.bytes+memoryPartStateBytes+s.pageOwnerSlots*memoryPageOwnerBytes), s.partBytes.Load())
					for _, page := range first.part.pages {
						require.Equal(t, 1, s.pageOwners[page])
					}
				})
				release()
				release = nil
				require.Zero(t, s.partBytes.Load())
				locked(func() {
					require.Empty(t, s.pageOwners)
					require.Zero(t, s.partRetiredBytes)
				})

				reopened, err := Open(dir, opts)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, reopened.Close()) })
				check(reopened.Snapshot(), len(rows))
				require.NoError(t, reopened.Write(t.Context(), rows))
				require.Equal(t, uint64(len(rows)), reopened.Snapshot().lsn)
				require.ErrorIs(t, reopened.Write(t.Context(), []Record{conflict}), ErrConflict)
			})
		}
	}
}

func TestMemoryStoreSharedPageAccounting(t *testing.T) {
	s := &Store{pageOwners: make(map[*memoryPage]int), resident: make(map[uint64]Record),
		summaries: make(map[string]*seriesSummary), wake: make(chan struct{}, 1)}
	rows := memoryStoreTestRows(t, true, 2)
	p := buildMemoryPart([]residentRow{{1, rows[0]}}, time.Now())
	q := buildMemoryPart([]residentRow{{2, rows[1]}}, time.Now())
	s.indexMu.Lock()
	first, second := s.ownPart(p, 1), s.ownPart(q, 1)
	s.indexMu.Unlock()
	require.Equal(t, int64(p.bytes+q.bytes+2*memoryPartStateBytes+2*memoryPageOwnerBytes+2*memoryPartSlotBytes), s.partBytes.Load())
	pinned, release, ok := s.pinResident(1)
	require.True(t, ok)
	defer func() {
		if release != nil {
			release()
		}
	}()
	merged := mergeMemoryParts([]*memoryPart{p, q})
	s.indexMu.Lock()
	latest := s.ownPart(merged, 2)
	s.retirePart(first)
	s.retirePart(second)
	s.indexMu.Unlock()
	require.Equal(t, int64(merged.bytes+p.indexBytes+2*memoryPartStateBytes+2*memoryPageOwnerBytes+4*memoryPartSlotBytes), s.partBytes.Load())
	require.Equal(t, retiredPartCharge(p), s.partRetiredBytes)
	// Publishing the current generation cannot reclaim a page still pinned
	// through the preceding generation, but its own index remains reclaimable.
	require.Equal(t, merged.indexBytes+memoryPartStateBytes+q.bytes-q.indexBytes+4*memoryPartSlotBytes, s.releasableParts([]*memoryPartState{latest}))
	s.indexMu.Lock()
	s.retirePart(latest)
	s.indexMu.Unlock()
	require.Equal(t, int64(p.bytes+memoryPartStateBytes+2*memoryPageOwnerBytes), s.partBytes.Load())
	require.Same(t, rows[0].native, pinned.native)
	release()
	release = nil
	require.Zero(t, s.partBytes.Load())
	require.Zero(t, s.partRetiredBytes)
	require.Empty(t, s.pageOwners)
	require.Zero(t, s.pageOwnerSlots)
}

func TestMemoryStoreMetadataCapacityStaysChargedUntilRelease(t *testing.T) {
	s := &Store{pageOwners: make(map[*memoryPage]int), resident: make(map[uint64]Record),
		summaries: make(map[string]*seriesSummary), wake: make(chan struct{}, 1)}
	rows := memoryStoreTestRows(t, true, 8)
	states := make([]*memoryPartState, len(rows))
	for i, row := range rows {
		p := buildMemoryPart([]residentRow{{uint64(i + 1), row}}, time.Now())
		s.indexMu.Lock()
		before := s.partBytes.Load()
		additional := s.partAddCharge(p)
		states[i] = s.ownPart(p, 1)
		s.indexMu.Unlock()
		require.Equal(t, before+int64(additional), s.partBytes.Load())
	}
	_, release, ok := s.pinResident(1)
	require.True(t, ok)
	defer func() {
		if release != nil {
			release()
		}
	}()
	s.indexMu.Lock()
	for _, state := range states[1:] {
		s.retirePart(state)
	}
	s.indexMu.Unlock()
	require.Len(t, s.pageOwners, 1)
	require.Equal(t, 8, s.pageOwnerSlots)
	require.Equal(t, 8, cap(s.parts))
	remaining := states[0].part.bytes + memoryPartStateBytes
	require.Equal(t, int64(remaining+8*(memoryPageOwnerBytes+memoryPartSlotBytes)), s.partBytes.Load())
	// Reusing a slot below the retained high-water mark must not reserve the
	// same map/list backing capacity for a second time.
	extra := buildMemoryPart([]residentRow{{9, rows[1]}}, time.Now())
	s.indexMu.Lock()
	additional := s.partAddCharge(extra)
	state := s.ownPart(extra, 1)
	s.indexMu.Unlock()
	require.Equal(t, extra.bytes+memoryPartStateBytes, additional)
	s.indexMu.Lock()
	s.retirePart(state)
	s.retirePart(states[0])
	s.indexMu.Unlock()
	require.Zero(t, cap(s.parts))
	require.Equal(t, int64(remaining+8*memoryPageOwnerBytes), s.partBytes.Load())
	require.Equal(t, 8, s.pageOwnerSlots)
	release()
	release = nil
	require.Zero(t, s.partBytes.Load())
	require.Zero(t, s.pageOwnerSlots)
	require.Empty(t, s.pageOwners)
}

func TestMemoryStoreRejectsWorkersWithoutAdmissionRoom(t *testing.T) {
	opts := DefaultStoreOptions()
	opts.HeadBytes = 1 << 20
	opts.BackgroundConcurrency = 16
	s, err := Open(t.TempDir(), opts)
	if s != nil {
		defer func() { require.NoError(t, s.Close()) }()
	}
	require.ErrorContains(t, err, "background work reservations")
	require.Nil(t, s)
	// The same budget remains usable with fewer worker reservations.
	opts.BackgroundConcurrency = 2
	s, err = Open(t.TempDir(), opts)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	require.NoError(t, s.Write(t.Context(), memoryStoreTestRows(t, false, 1)))
}

func TestMemoryStoreHeadPinDoesNotBecomeANewHotGeneration(t *testing.T) {
	for _, scan := range []bool{false, true} {
		name := "point"
		if scan {
			name = "scan"
		}
		t.Run(name, func(t *testing.T) {
			opts := DefaultStoreOptions()
			opts.Durability = "memory"
			opts.FlushInterval = time.Hour
			opts.GroupWait = 0
			dir := t.TempDir()
			s, err := Open(dir, opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			// Select a nonempty scan for the scan subtest.
			row := memoryStoreTestRows(t, scan, 2)[1]
			require.NoError(t, s.Write(t.Context(), []Record{row}))
			pinned, release, ok := s.pinResident(1)
			require.True(t, ok)
			t.Cleanup(func() {
				if release != nil {
					release()
				}
			})
			// Another series advances the window without replacing this series'
			// latest LSN. Its old Head row becomes a part while the pin is live.
			other := memoryStoreTestRows(t, false, 1)[0]
			other.Series = `{"__name__":"other"}`
			other.Time = geoWindowWidth
			require.NoError(t, s.Write(t.Context(), []Record{other}))
			require.Eventually(t, func() bool {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				return s.pinned[1] != nil && s.pinned[1].retired != 0
			}, 5*time.Second, time.Millisecond)
			require.Equal(t, int64(residentCharge(row)), s.retiredBytes.Load())
			before, err := s.Snapshot().Range(t.Context(), row.Series, 0, geoWindowWidth)
			require.NoError(t, err)
			require.Len(t, before, 1)
			require.NoError(t, s.Close())
			func() {
				s.indexMu.RLock()
				defer s.indexMu.RUnlock()
				_, cached := s.hot[1]
				require.False(t, cached, "a Head pin must not be reused for a reconstructed part/cache row")
				_, resident := s.resident[1]
				require.False(t, resident)
			}()
			require.Equal(t, int64(residentCharge(row)), s.retiredBytes.Load())
			body, err := recordBody(pinned)
			require.NoError(t, err)
			require.Equal(t, before[0].Body, body)
			release()
			release = nil
			require.Zero(t, s.retiredBytes.Load())
			require.Zero(t, s.partBytes.Load())
			reopened, err := Open(dir, opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, reopened.Close()) })
			got, err := reopened.Snapshot().Range(t.Context(), row.Series, 0, geoWindowWidth)
			require.NoError(t, err)
			require.Equal(t, before, got)
			newer := row
			newer.Time++
			require.NoError(t, reopened.Write(t.Context(), []Record{newer}))
			got, err = reopened.Snapshot().Range(t.Context(), row.Series, 0, geoWindowWidth)
			require.NoError(t, err)
			require.Len(t, got, 2)
			require.Equal(t, newer.Time, got[1].Time)
		})
	}
}

func TestMemoryStoreReclaimSubtractsInFlightFlush(t *testing.T) {
	for _, pinned := range []bool{false, true} {
		name := "reclaimable"
		if pinned {
			name = "query-pinned"
		}
		t.Run(name, func(t *testing.T) {
			const budget = 100 << 10
			target := budget / 5 * 3
			s := &Store{
				opts:       StoreOptions{HeadBytes: budget, FlushInterval: time.Hour, BackgroundConcurrency: 2},
				pageOwners: make(map[*memoryPage]int), resident: make(map[uint64]Record),
				summaries: make(map[string]*seriesSummary), wake: make(chan struct{}, 1),
				maintenance: make(chan maintenanceResult, 2), storage: &chunkDisk{workBytes: 1 << 20},
				activeBytes: target,
			}
			part := buildMemoryPart([]residentRow{{1, Record{Series: "test", Time: 1, Body: make([]byte, 20<<10)}}}, time.Now())
			s.indexMu.Lock()
			state := s.ownPart(part, 1)
			s.indexMu.Unlock()
			s.prepareFlushParts([]*memoryPartState{state})
			s.jobs = []*maintenanceJob{{kind: flushParts, parts: []*memoryPartState{state}}}
			if pinned {
				_, release, ok := s.pinResident(1)
				require.True(t, ok)
				defer release()
			}
			row := memoryStoreTestRows(t, false, 1)[0]
			row.Time = 2
			s.resident[2] = row
			owner := &seriesSummary{}
			chunk := &headChunk{owner: owner, first: headKey{time: 2, lsn: 2}, count: 1, charge: target, born: time.Now()}
			owner.head = chunk
			s.active.add(chunk)
			s.oldest, s.youngest = chunk, chunk
			// There is no coordinator goroutine in this model. A newly launched
			// build only reads immutable input and sends a buffered completion.
			t.Cleanup(func() {
				for range len(s.jobs) - 1 {
					select {
					case result := <-s.maintenance:
						require.NoError(t, result.err)
					case <-time.After(5 * time.Second):
						t.Error("background model did not finish")
					}
				}
			})
			require.Greater(t, s.usedHeadBytes(), budget-budget/4)
			if pinned {
				require.Equal(t, memoryPartSlotBytes, s.inFlightReclaim(), "the live-part list can be emptied, but the pinned index/page/map cannot")
			} else {
				require.Equal(t, int(s.partBytes.Load()), s.inFlightReclaim())
				require.Equal(t, target, s.usedHeadBytes()-s.inFlightReclaim())
			}
			s.startWork()
			require.Equal(t, pinned, chunk.frozen)
			if pinned {
				// This modeled chunk holds 60% of Head, so it already meets the
				// byte target even with an existing flush and a fresh ready age.
				require.Len(t, s.jobs, 2)
				require.Equal(t, buildHead, s.jobs[1].kind)
			} else {
				require.Len(t, s.jobs, 1)
				require.Equal(t, target, s.activeBytes)
			}
		})
	}
}

func TestMemoryStoreCachedReclaimTracksPinsAndMetadata(t *testing.T) {
	s := &Store{pageOwners: make(map[*memoryPage]int), resident: make(map[uint64]Record),
		summaries: make(map[string]*seriesSummary), wake: make(chan struct{}, 1)}
	rows := memoryStoreTestRows(t, true, 8)
	resident := make([]residentRow, len(rows))
	for i, row := range rows {
		resident[i] = residentRow{uint64(i + 1), row}
	}
	p := buildMemoryPart(resident, time.Now())
	s.indexMu.Lock()
	state := s.ownPart(p, 1)
	s.indexMu.Unlock()
	batch := []*memoryPartState{state}
	want := s.releasableParts(batch)
	s.prepareFlushParts(batch)
	s.jobs = []*maintenanceJob{{kind: flushParts, parts: batch}}
	require.True(t, state.busy)
	require.True(t, state.flushReclaimCached)
	require.Equal(t, len(p.pages), state.flushPages)
	require.Equal(t, p.bytes-p.indexBytes, state.flushPageBytes)
	require.Equal(t, want, s.inFlightReclaim())

	// A query arriving after preparation retains the entire part. Releasing
	// that pin makes the original estimate usable without rebuilding its cache.
	_, release, ok := s.pinResident(1)
	require.True(t, ok)
	require.Equal(t, cap(s.parts)*memoryPartSlotBytes, s.inFlightReclaim())
	release()
	require.Equal(t, want, s.inFlightReclaim())

	// Another builder can publish unrelated pages while the flush is running.
	// The in-flight job must stop claiming the global map and part-list storage.
	q := buildMemoryPart([]residentRow{{9, rows[0]}}, time.Now())
	s.indexMu.Lock()
	other := s.ownPart(q, 1)
	s.indexMu.Unlock()
	require.Equal(t, memoryPartStateBytes+p.bytes, s.inFlightReclaim())
	s.indexMu.Lock()
	s.retirePart(other)
	s.indexMu.Unlock()
	// The map/list retain their increased capacities; credit their current
	// charge only after this flush once again owns all remaining live pages.
	require.Equal(t, int(s.partBytes.Load()), s.inFlightReclaim())
	s.indexMu.Lock()
	s.retirePart(state)
	s.indexMu.Unlock()
	require.Zero(t, s.partBytes.Load())
}

func TestMemoryStoreCachedReclaimKeepsSharedPagesConservative(t *testing.T) {
	s := &Store{pageOwners: make(map[*memoryPage]int), resident: make(map[uint64]Record),
		summaries: make(map[string]*seriesSummary), wake: make(chan struct{}, 1)}
	rows := memoryStoreTestRows(t, true, 2)
	p := buildMemoryPart([]residentRow{{1, rows[0]}}, time.Now())
	q := buildMemoryPart([]residentRow{{2, rows[1]}}, time.Now())
	s.indexMu.Lock()
	first, second := s.ownPart(p, 1), s.ownPart(q, 1)
	s.indexMu.Unlock()
	_, releaseOld, ok := s.pinResident(1)
	require.True(t, ok)
	defer func() {
		if releaseOld != nil {
			releaseOld()
		}
	}()
	merged := mergeMemoryParts([]*memoryPart{p, q})
	s.indexMu.Lock()
	state := s.ownPart(merged, 2)
	s.retirePart(first)
	s.retirePart(second)
	s.indexMu.Unlock()
	batch := []*memoryPartState{state}
	want := s.releasableParts(batch)
	s.prepareFlushParts(batch)
	s.jobs = []*maintenanceJob{{kind: flushParts, parts: batch}}
	require.Equal(t, 1, state.flushPages)
	require.Equal(t, q.pages[0].bytes, state.flushPageBytes)
	require.Equal(t, want, s.inFlightReclaim())

	// Retiring the old reader makes another page exclusive. The cached bound
	// intentionally remains smaller rather than rescanning all scan pages.
	releaseOld()
	releaseOld = nil
	require.Equal(t, 1, s.pageOwners[p.pages[0]])
	require.Equal(t, want, s.inFlightReclaim())
	require.Less(t, s.inFlightReclaim(), int(s.partBytes.Load()))
	_, releaseCurrent, ok := s.pinResident(2)
	require.True(t, ok)
	require.Equal(t, cap(s.parts)*memoryPartSlotBytes, s.inFlightReclaim())
	releaseCurrent()
	require.Equal(t, want, s.inFlightReclaim())
	s.indexMu.Lock()
	s.retirePart(state)
	s.indexMu.Unlock()
	require.Zero(t, s.partBytes.Load())
}
