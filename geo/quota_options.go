// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"maps"
	"math/bits"
	"strconv"
	"strings"
	"unsafe"
)

// StageQuota sets a guaranteed minimum and a percentage cap. Percentages
// are decimal percentages of MemoryBytes, with at most two fractional digits.
// Explicit byte limits, such as DecodeBytes, take precedence over Percent.
// Use QueryCachePercent for the query cache cap, retaining its integer range.
type StageQuota struct {
	MinBytes            int
	MinPercent, Percent string
}

// StageBudget describes an enabled stage at startup, in bytes. All fields
// are zero for disabled stages. Current targets are reported by the ledger.
type StageBudget struct {
	Minimum, Initial, Limit int
}

var quotaNames = [stageCount]string{
	cacheStage: "query-cache", decodeStage: "decode", queueStage: "write-queue",
	bufferStage: "wal-buffers", inflightStage: "wal-inflight", activeStage: "active-head",
	frozenStage: "frozen-head", partStage: "memory-parts", workStage: "background",
	retiredStage: "retired", metadataStage: "metadata", recoveryStage: "recovery",
}

// StageBudgets returns a copy of the startup budgets keyed by configuration
// name. For unresolved options the values are zero, but the keys are valid.
func (o StoreOptions) StageBudgets() map[string]StageBudget {
	out := make(map[string]StageBudget, stageCount-1)
	for i := stage(1); i < stageCount; i++ {
		out[quotaNames[i]] = StageBudget{o.floors[i], o.goals[i], o.limits[i]}
	}
	return out
}

// Parse in hundredths of one percent. Floating point multiplication can
// round the last byte up, even when the user supplies an exact percentage.
func quotaPercent(s string, total int) (int, error) {
	integer, fraction, dot := strings.Cut(s, ".")
	if integer == "" || dot && (fraction == "" || len(fraction) > 2) {
		return 0, fmt.Errorf("expected a decimal percentage with at most two decimal places, got %q", s)
	}
	for _, part := range []string{integer, fraction} {
		for _, c := range part {
			if c < '0' || c > '9' {
				return 0, fmt.Errorf("invalid percentage %q", s)
			}
		}
	}
	bp, err := strconv.ParseUint(integer+fraction+strings.Repeat("0", 2-len(fraction)), 10, 16)
	if err != nil || bp == 0 || bp > 10000 {
		return 0, fmt.Errorf("percentage %q outside 0.01 to 100", s)
	}
	n := total/10000*int(bp) + total%10000*int(bp)/10000
	if n == 0 {
		return 0, fmt.Errorf("%s%% of %d bytes rounds to zero", s, total)
	}
	return n, nil
}

func (o *StoreOptions) stageLimits() [stageCount]*int {
	return [stageCount]*int{
		cacheStage: &o.QueryCacheBytes, decodeStage: &o.DecodeBytes, queueStage: &o.WriteQueueBytes,
		bufferStage: &o.WALBuffersBytes, inflightStage: &o.WALInflightBytes, activeStage: &o.ActiveHeadBytes,
		frozenStage: &o.FrozenHeadBytes, partStage: &o.MemoryPartsBytes, workStage: &o.BackgroundBytes,
		retiredStage: &o.RetiredBytes, metadataStage: &o.MetadataBytes, recoveryStage: &o.RecoveryBytes,
	}
}

// Resolve percentage caps before applying any dependent defaults. Validate
// even the percentages that will be overridden by explicit byte counts.
func (o *StoreOptions) resolveQuotaInputs() error {
	switch o.MemoryPolicy {
	case "":
		o.MemoryPolicy = "adaptive"
	case "adaptive", "fixed":
	default:
		return fmt.Errorf("invalid Geo memory-policy %q, expected adaptive or fixed", o.MemoryPolicy)
	}
	o.StageQuotas = maps.Clone(o.StageQuotas)
	o.floors = [stageCount]int{}
	limits := o.stageLimits()
	for name, q := range o.StageQuotas {
		s := stage(1)
		for s < stageCount && quotaNames[s] != name {
			s++
		}
		if s == stageCount {
			return fmt.Errorf("unknown Geo quota stage %q", name)
		}
		if (s == bufferStage || s == inflightStage) && o.Durability == "memory" || s == cacheStage && o.QueryCacheBytes == 0 {
			return fmt.Errorf("configured Geo %s quota for disabled stage", name)
		}
		if q.MinBytes < 0 || q.MinBytes > o.MemoryBytes {
			return fmt.Errorf("invalid Geo %s-min-bytes %d for %d bytes", name, q.MinBytes, o.MemoryBytes)
		}
		o.floors[s] = q.MinBytes
		if q.MinPercent != "" {
			n, err := quotaPercent(q.MinPercent, o.MemoryBytes)
			if err != nil {
				return fmt.Errorf("invalid Geo %s-min-percent: %w", name, err)
			}
			if q.MinBytes == 0 {
				o.floors[s] = n
			}
		}
		if q.Percent != "" {
			if s == cacheStage {
				return errors.New("use QueryCachePercent for Geo query-cache-percent")
			}
			n, err := quotaPercent(q.Percent, o.MemoryBytes)
			if err != nil {
				return fmt.Errorf("invalid Geo %s-percent: %w", name, err)
			}
			if *limits[s] == 0 {
				*limits[s] = n
			}
		}
	}
	for s := stage(1); s < stageCount; s++ {
		v := *limits[s]
		if v < 0 || v > o.MemoryBytes {
			return fmt.Errorf("invalid Geo %s-bytes %d for %d bytes", quotaNames[s], v, o.MemoryBytes)
		}
	}
	return nil
}

const minimumPointPayload = int(unsafe.Sizeof(memoryPage{})) + 16

// Derive the smallest unit accepted by the v2 receiver. One Point uses a
// column page with a pair of float64 coordinates and a leased input array.
// The first definition is paid by metadata, not by the WAL encoding blocks.
func (o *StoreOptions) quotaMinimums() [stageCount]int {
	page := &memoryPage{inputs: &decodeArray[nativeObservation]{}}
	r := &Record{native: &nativeObservation{pointPage: page}}
	payload := minimumPointPayload
	block := inputBlockBytes(r, 1)
	index := headBaseBytes + headRowBytes
	retained := payload + block + recordBytes
	staged := int(unsafe.Sizeof(readableBatch{})) + int(unsafe.Sizeof(chunkPart{})) + 24 + 16
	return [stageCount]int{
		decodeStage: max(minimumInputBytes, retained), queueStage: payload + block + o.queueReservationBytes(),
		bufferStage:   o.WALBuffers * o.WALBufferBytes,
		inflightStage: payload + block + index + o.walDescriptorBytes() + walItemBytes + walFreshBytes,
		activeStage:   payload + index, frozenStage: payload + index, partStage: payload + partIndexSize(1, 1, 1),
		workStage: o.minWork(), retiredStage: max(payload, staged),
		metadataStage: o.controlBytes() + max(initialSeriesBytes, definitionBytes("a")+pendingDefinitionBytes+claimBytes),
		cacheStage:    cacheDirectoryBytes(o.QueryCacheBytes), recoveryStage: minimumInputBytes,
	}
}

func (o *StoreOptions) resolveQuotas(files int) error {
	b := min(16<<20, o.MemoryBytes/256)
	required := o.quotaMinimums()
	floors := [stageCount]int{
		decodeStage: 2 * b, queueStage: 2 * b, inflightStage: b, activeStage: 2 * b,
		frozenStage: 2 * b, partStage: 4 * b, retiredStage: b / 4, metadataStage: 2 * b, recoveryStage: b,
	}
	goals := [stageCount]int{
		decodeStage: 12 * b, queueStage: 8 * b, inflightStage: 4 * b, activeStage: 16 * b,
		frozenStage: 16 * b, partStage: 32 * b, retiredStage: b, metadataStage: 4 * b, cacheStage: 8 * b,
		workStage: o.minWork() + (min(o.FlushConcurrency, 2)-1)*o.FlushWorkBytes,
	}
	if o.SeriesPages && o.QueryCacheBytes > 0 {
		// Only a soft target. Page allocation starts with a read and
		// still yields to writer and global memory pressure.
		goals[cacheStage] = max(goals[cacheStage], min(o.QueryCacheBytes, o.MemoryBytes/5))
	}
	if n := 4096 + partIndexSize(1, 1, 1) + 16; o.BuildWorkBytes < n {
		return fmt.Errorf("configured Geo build-work-bytes %d below minimum %d (short by %d bytes)", o.BuildWorkBytes, n, n-o.BuildWorkBytes)
	}
	if n := required[partStage]; o.MemoryPartMaxBytes < n {
		return fmt.Errorf("configured Geo memory-part-max-bytes %d below minimum %d (short by %d bytes)", o.MemoryPartMaxBytes, n, n-o.MemoryPartMaxBytes)
	}
	explicitMetadata := o.floors[metadataStage] > 0
	for s, p := range o.stageLimits() {
		if p == nil {
			continue
		}
		limit := *p
		o.limits[s] = limit
		if limit == 0 {
			o.goals[s] = 0
			continue
		}
		if required[s] > limit {
			return fmt.Errorf("configured Geo %s-bytes %d below structural minimum %d (short by %d bytes)", quotaNames[s], limit, required[s], required[s]-limit)
		}
		f := o.floors[s]
		switch {
		case stage(s) == bufferStage:
			if f > required[s] {
				return fmt.Errorf("configured Geo wal-buffers minimum %d exceeds initial physical capacity %d", f, required[s])
			}
			f = required[s]
		case f == 0:
			f = min(limit, max(required[s], floors[s]))
		case f > limit || f < required[s]:
			return fmt.Errorf("configured Geo %s minimum %d outside [%d, %d] (short by %d bytes)", quotaNames[s], f, required[s], limit, max(required[s]-f, f-limit))
		}
		o.floors[s] = f
		o.goals[s] = min(limit, max(f, goals[s]))
	}
	if n := o.minimumBytes(); n > o.MemoryBytes {
		return fmt.Errorf("configured Geo memory-bytes %d below minimum %d (online %d, recovery %d, short by %d bytes)", o.MemoryBytes, n, o.onlineMinimum(), o.RecoveryMinimumBytes(), n-o.MemoryBytes)
	}
	// Optional mapping slots may use spare metadata capacity. Account for
	// space already protected by F, but never raise an explicit minimum.
	ceiling := o.floors[metadataStage]
	if !explicitMetadata {
		ceiling = min(o.MetadataBytes, ceiling+o.MemoryBytes-o.minimumBytes())
	}
	spare := ceiling - required[metadataStage]
	o.mappingSlots = min(maxMappingSlots, files/128, o.MetadataBytes/(256<<10), spare/mappingControlBytes)
	o.floors[metadataStage] = max(o.floors[metadataStage], required[metadataStage]+o.mappingSlots*mappingControlBytes)
	// On small stores, coordinator scratch can consume all of 4b. Budget
	// initial dictionary headroom as a target, never a new mandatory floor.
	o.goals[metadataStage] = min(o.MetadataBytes, max(o.goals[metadataStage], o.floors[metadataStage], o.controlBytes()+(2<<20)))
	o.fitGoals()
	o.goals[workStage] = alignFlushGoal(o.goals[workStage], o.floors[workStage], min(o.BackgroundBytes, o.minWork()+o.FlushWorkBytes))
	if o.autoActiveBuffer {
		o.ActiveBufferBytes = max(required[activeStage], o.goals[activeStage]/16)
	}
	if o.autoPartTarget {
		o.MemoryPartTargetBytes = min(o.MemoryPartMaxBytes, max(required[partStage], o.goals[partStage]/2/o.MemoryPartsTargetCount))
	}
	if o.autoPartFlush {
		o.MemoryPartsFlushBytes = o.goals[partStage] * 3 / 4
	}
	return nil
}

// Scale only the elastic share. Full-width multiplication avoids overflow
// even when all the validated stage limits are close to the global limit.
func (o *StoreOptions) fitGoals() {
	available := o.MemoryBytes - o.onlineMinimum()
	want := 0
	for s := stage(1); s < recoveryStage; s++ {
		want += o.goals[s] - o.floors[s]
	}
	if want <= available {
		return
	}
	for s := stage(1); s < recoveryStage; s++ {
		o.goals[s] = o.floors[s] + targetShare(o.goals[s]-o.floors[s], available, want)
	}
}

func targetShare(want, capacity, total int) int {
	hi, lo := bits.Mul64(uint64(want), uint64(capacity))
	share, _ := bits.Div64(hi, lo, uint64(total))
	return int(share)
}

// OnlineMinimumBytes reports the simultaneous guarantees for an empty store.
func (o StoreOptions) OnlineMinimumBytes() int { return o.onlineMinimum() }

// ProgressBytes returns the protected allowance for moving the oldest input.
func (StoreOptions) ProgressBytes() int { return progressBytes }

func (o *StoreOptions) onlineMinimum() int {
	n := o.InstallReserveBytes + progressBytes
	for s := stage(1); s < recoveryStage; s++ {
		n += o.floors[s]
	}
	return n
}

// RecoveryMinimumBytes reports the recovery budget for an empty database.
// Existing series and oversized frames require a separate check at open.
func (o StoreOptions) RecoveryMinimumBytes() int {
	return o.floors[bufferStage] + o.floors[workStage] + o.floors[metadataStage] + o.floors[recoveryStage]
}
