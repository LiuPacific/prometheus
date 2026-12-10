// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMemorySchedulerFlushPayloadBoundary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		head    int
		rows    int
		payload []int
		want    int
		full    bool
	}{
		{"scan-exact-target", 256 << 20, 1, []int{24 << 20, 24 << 20, 24 << 20, 24 << 20, 24 << 20}, 4, true},
		{"next-whole-part-cannot-cross-target", 256 << 20, 1, []int{60 << 20, 60 << 20}, 1, true},
		{"one-oversized-part-stays-complete", 256 << 20, 1, []int{128 << 20, 8 << 20}, 1, true},
		{"smaller-head-scales-target", 64 << 20, 1, []int{10 << 20, 10 << 20, 10 << 20}, 2, true},
		{"larger-head-keeps-absolute-cap", 1024 << 20, 1, []int{32 << 20, 32 << 20, 32 << 20, 32 << 20}, 3, true},
		{"point-before-oversized-scan-stays-separate", 256 << 20, 1, []int{0, 128 << 20}, 1, true},
		{"point-row-bound-remains", 256 << 20, 10000, []int{0, 0, 0, 0}, 3, true},
		{"mixed-below-payload-target", 256 << 20, 8000, []int{5 << 20, 5 << 20, 5 << 20, 5 << 20}, 4, true},
		{"small-scan-batch-not-mature", 256 << 20, 1, []int{4 << 20, 4 << 20}, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Store{opts: StoreOptions{HeadBytes: tc.head}, storage: &chunkDisk{workBytes: 4 << 20}}
			oldest := time.Now()
			parts := make([]*memoryPartState, len(tc.payload))
			for i, payload := range tc.payload {
				parts[i] = &memoryPartState{part: &memoryPart{
					rows: make([]memoryPartRow, tc.rows), sourceBytes: payload,
					oldest: oldest.Add(time.Duration(i) * time.Millisecond),
				}}
			}
			batch, full := s.selectFlushBatch(parts)
			require.Len(t, batch, tc.want)
			require.Equal(t, tc.full, full)
			for i, p := range batch {
				require.Same(t, parts[i], p, "selection retains each complete oldest part")
				require.Len(t, p.part.rows, tc.rows)
			}
			payload := 0
			for _, p := range batch {
				payload += p.part.sourceBytes
			}
			limit := min(96<<20, tc.head/8*3)
			if parts[0].part.sourceBytes > limit {
				require.Len(t, batch, 1, "only the first complete oversized part can exceed the cap")
			} else {
				require.LessOrEqual(t, payload, limit)
			}
		})
	}
}

// Model the page's declared retained-body charge without allocating tens of
// MiB of irrelevant geometry. Both indexes and ownership accounting are real.
func schedulerPayloadPart(t *testing.T, s *Store, payload int) {
	t.Helper()
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	s.last++
	page := &memoryPage{sourceBytes: payload, bytes: payload + 256}
	p := &memoryPart{
		rows:  []memoryPartRow{{series: "scan", time: int64(s.last), sequence: s.last, page: page}},
		byLSN: []int{0}, pages: []*memoryPage{page}, oldest: time.Now(),
	}
	p.finishIndex()
	s.ownPart(p, 1)
}

func TestMemorySchedulerMergePayloadBound(t *testing.T) {
	for _, tc := range []struct {
		name      string
		count     int
		payload   int
		quiet     bool
		wantJobs  int
		wantParts int
	}{
		{"four-scans-fit-exactly", 4, 8 << 20, false, 1, 4},
		{"eight-scans-form-two-bounded-merges", 8, 8 << 20, false, 2, 4},
		{"four-scans-exceed-limit", 4, 9 << 20, false, 0, 0},
		{"quiet-pair-cannot-exceed-limit", 2, 20 << 20, true, 0, 0},
		{"point-eight-way-unchanged", 8, 0, false, 1, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := schedulerModel(t)
			s.opts.HeadBytes = 256 << 20
			for range tc.count {
				schedulerPayloadPart(t, s, tc.payload)
			}
			s.lastWrite = time.Now()
			if tc.quiet {
				s.lastWrite = s.lastWrite.Add(-101 * time.Millisecond)
			}
			s.startWork()
			require.Len(t, s.jobs, tc.wantJobs)
			for _, job := range s.jobs {
				require.Equal(t, mergeParts, job.kind)
				require.Len(t, job.parts, tc.wantParts)
			}
			for len(s.jobs) > 0 {
				result := schedulerFinish(t, s)
				require.LessOrEqual(t, result.part.sourceBytes, 32<<20)
			}
			require.LessOrEqual(t, s.usedHeadBytes(), s.opts.HeadBytes)
		})
	}
}

func TestMemorySchedulerHeadSourceBatchBound(t *testing.T) {
	for _, tc := range []struct {
		name    string
		charges []int
		want    int
	}{
		{"source-budget-stops-before-next-chunk", []int{8 << 20, 8 << 20, 8 << 20}, 2},
		{"first-whole-oversized-chunk-remains-complete", []int{24 << 20, 8 << 20}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := schedulerModel(t)
			s.opts.HeadBytes = 256 << 20
			var chunks []*headChunk
			for _, charge := range tc.charges {
				schedulerAddFrozen(t, s, 1)
				chunk := s.ready.last
				// Use a declared source charge to isolate selection from geometry
				// allocation. The source row and all queue ownership are real.
				delta := charge - chunk.charge
				chunk.charge = charge
				s.readyBytes += delta
				s.frozenBytes += delta
				chunks = append(chunks, chunk)
			}
			require.True(t, s.startHeadBuild())
			require.Len(t, s.jobs, 1)
			require.Equal(t, chunks[:tc.want], s.jobs[0].chunks)
			require.Equal(t, len(tc.charges)-tc.want, s.readyRows)
			remaining := 0
			for _, charge := range tc.charges[tc.want:] {
				remaining += charge
			}
			require.Equal(t, remaining, s.readyBytes)
			result := schedulerFinish(t, s)
			require.Equal(t, tc.want, result.part.count())
			require.LessOrEqual(t, s.usedHeadBytes(), s.opts.HeadBytes)
		})
	}
}
