// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"math"
	"syscall"
	"time"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/prometheus/client_golang/prometheus"
)

// StoreOptions configures independent limits. Omitted limits are derived once
// at open. A zero GroupWait requests immediate dispatch of ready input.
type StoreOptions struct {
	// MemoryBytes overrides MemoryPercent. MemoryBase selects either
	// available memory at startup or the machine/container capacity.
	MemoryBase               string
	memorySource             string
	MemoryPercent            int
	memoryBase, mappingSlots int
	MemoryBytes              int
	DecodeBytes              int
	WriteQueueBytes          int
	DecodeWaiters            int
	InputFragmentBytes       int
	WALWriters               int
	WALBuffers               int
	WALBufferBytes           int
	WALInflightBytes         int
	WALInflightGroups        int
	WALSyncBytes             int
	WALSyncBatches           int
	WALSegmentBytes          int
	ActiveHeadBytes          int
	FrozenHeadBytes          int
	MemoryPartsBytes         int
	// QueryCacheBytes bounds reusable columns and locators after Head handoff.
	// Zero disables retention unless QueryCachePercent is set.
	QueryCacheBytes                                    int
	QueryCachePercent                                  int
	RetiredBytes                                       int
	MetadataBytes                                      int
	BackgroundBytes                                    int
	BuildWorkBytes                                     int
	InstallReserveBytes                                int
	ActiveBufferBytes                                  int
	MemoryPartTargetBytes                              int
	MemoryPartMaxBytes                                 int
	MemoryPartsTargetCount                             int
	MemoryPartsMaxCount                                int
	MemoryMergeMaxInputs                               int
	MemoryMergeSizeRatio                               int
	MemoryPartsFlushBytes                              int
	FlushBatchBytes                                    int
	FlushBatchRows                                     int
	FlushWorkBytes                                     int
	FlushConcurrency                                   int
	FlushPublishBatches                                int
	BackgroundConcurrency                              int
	FlushMetadataBytes                                 int
	FlushOpenFiles                                     int
	DecodeWait, GroupWait, ActiveMaxAge, FlushInterval time.Duration
	Durability                                         string
	Registerer                                         prometheus.Registerer
}

// DefaultStoreOptions leaves dependent defaults unset so a subsequent change
// to MemoryBytes or Durability recomputes all automatic values.
func DefaultStoreOptions() StoreOptions {
	return StoreOptions{Durability: "wal", GroupWait: time.Millisecond, MemoryPercent: defaultMemoryPercent, MemoryBase: "available"}
}

const (
	defaultMemoryPercent = 60
	historyScratchBytes  = 64 << 10
	historyBytes         = historyWorkers * historyScratchBytes
	progressBytes        = 1 << 20
	minimumInputBytes    = 64 << 10
	initialSeriesBytes   = 1024
	minOpenFiles         = 16
)

// Settings returns the resolved startup configuration.
func (s *Store) Settings() StoreOptions {
	opts := s.opts
	opts.Registerer = nil
	return opts
}

// MemoryBaseBytes reports the effective capacity used to derive a percentage.
func (o StoreOptions) MemoryBaseBytes() int { return o.memoryBase }

// MinimumBytes reports the minimum budget for the resolved startup layout.
func (o StoreOptions) MinimumBytes() int { return o.minimumBytes() }

// MemoryBaseSource reports which measurement determined the effective base.
func (o StoreOptions) MemoryBaseSource() string { return o.memorySource }

type hostLimits struct {
	memory, files int
	available     int
	source        string
}

func effectiveMemory(host, group uint64) int {
	if host == 0 || group > 0 && group < host {
		host = group
	}
	if host > math.MaxInt {
		return 0
	}
	return int(host)
}

func detectLimits() hostLimits {
	var h hostLimits
	system, _ := memlimit.FromSystem()
	group, _ := memlimit.FromCgroup()
	h.memory = effectiveMemory(system, group)
	h.detectAvailable("/proc", "/sys/fs/cgroup")
	var lim syscall.Rlimit
	if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &lim) == nil && lim.Cur <= math.MaxInt {
		// Leave half of all descriptors for the TSDB, API, readers and logging.
		h.files = int(lim.Cur / 2)
	} else {
		h.files = 128
	}
	return h
}

// Idle coordinator scratch is part of J, independent of the size of a
// previously admitted group. Speculative growth is covered only while in Q.
func (o StoreOptions) groupCache() int { return min(o.MetadataBytes/16, 2<<20) }

func (o StoreOptions) controlBytes() int {
	// Coordinator, fixed maps, bounded worker channels and completion slots.
	return (64 << 10) + requestBytes + o.groupCache() + o.BackgroundConcurrency*1024 + o.WALBuffers*512 + o.WALInflightGroups*walSlotControlBytes + o.mappingSlots*mappingControlBytes
}

func (o StoreOptions) minWork() int {
	return historyBytes + o.FlushMetadataBytes + o.FlushWorkBytes
}

func (o StoreOptions) minimumBytes() int {
	return o.controlBytes() + cacheDirectoryBytes(o.QueryCacheBytes) + o.WALBufferBytes*o.WALBuffers + o.minWork() + o.InstallReserveBytes + progressBytes + minimumInputBytes + initialSeriesBytes
}

func (o StoreOptions) resolve(h hostLimits) (StoreOptions, error) {
	var empty StoreOptions
	if o.Durability == "" {
		o.Durability = "wal"
	}
	if o.Durability != "wal" && o.Durability != "memory" {
		return empty, fmt.Errorf("unknown Geo durability %q", o.Durability)
	}
	if o.GroupWait < 0 || o.DecodeWait < 0 || o.ActiveMaxAge < 0 || o.FlushInterval < 0 {
		return empty, errors.New("negative Geo duration")
	}
	if o.DecodeWait == 0 {
		o.DecodeWait = 25 * time.Millisecond
	}
	if o.ActiveMaxAge == 0 {
		o.ActiveMaxAge = time.Second
	}
	if o.FlushInterval == 0 {
		o.FlushInterval = 5 * time.Second
	}
	if o.MemoryPercent < 0 || o.MemoryPercent >= 100 {
		return empty, errors.New("configured Geo memory-percent must be between 1 and 99")
	}
	switch o.MemoryBase {
	case "":
		o.MemoryBase = "available"
	case "available", "capacity":
	default:
		return empty, fmt.Errorf("unknown Geo memory-base %q", o.MemoryBase)
	}
	o.memoryBase, o.memorySource = h.memory, "capacity"
	o.mappingSlots = 0
	if o.MemoryBytes == 0 {
		if o.MemoryBase == "available" && h.source != "" && (h.memory == 0 || h.available < h.memory) {
			o.memoryBase, o.memorySource = h.available, h.source
		}
		if o.memoryBase <= 0 {
			return empty, errors.New("cannot detect available system memory for GeoStore, set --storage.geo.memory-bytes")
		}
		if o.MemoryPercent == 0 {
			o.MemoryPercent = defaultMemoryPercent
		}
		// Integer arithmetic, rounded down without multiplying two large values.
		o.MemoryBytes = o.memoryBase/100*o.MemoryPercent + o.memoryBase%100*o.MemoryPercent/100
	} else {
		o.MemoryPercent = 0
	}
	t := o.MemoryBytes
	if t < 32 || t > math.MaxInt/16 || h.memory > 0 && t >= h.memory {
		return empty, fmt.Errorf("invalid Geo memory-bytes %d with host limit %d", t, h.memory)
	}
	auto := func(value *int, fallback int) {
		if *value == 0 {
			*value = fallback
		}
	}
	if o.QueryCachePercent < 0 || o.QueryCachePercent >= 100 {
		return empty, errors.New("configured Geo query-cache-percent must be between 1 and 99 when enabled")
	}
	if o.QueryCacheBytes < 0 || o.QueryCacheBytes > t {
		return empty, errors.New("configured Geo query-cache-bytes must fit memory-bytes")
	}
	if o.QueryCacheBytes == 0 {
		o.QueryCacheBytes = t/100*o.QueryCachePercent + t%100*o.QueryCachePercent/100
	} else {
		o.QueryCachePercent = 0
	}
	if o.QueryCacheBytes > 0 && o.QueryCacheBytes < cacheDirectoryBytes(o.QueryCacheBytes)+headBaseBytes+headRowBytes {
		return empty, errors.New("configured Geo query cache cannot hold a locator page")
	}
	u := t / 32
	auto(&o.DecodeBytes, 16*u)
	auto(&o.WriteQueueBytes, 16*u)
	auto(&o.ActiveHeadBytes, 8*u)
	auto(&o.FrozenHeadBytes, 12*u)
	auto(&o.MemoryPartsBytes, 16*u)
	auto(&o.RetiredBytes, 2*u)
	auto(&o.MetadataBytes, 8*u)
	auto(&o.InputFragmentBytes, 256<<10)
	auto(&o.BackgroundConcurrency, 2)
	auto(&o.FlushConcurrency, min(2, o.BackgroundConcurrency))
	auto(&o.FlushPublishBatches, 2)
	auto(&o.FlushMetadataBytes, 1<<20)
	auto(&o.FlushWorkBytes, 16<<20)
	auto(&o.BuildWorkBytes, 4<<20)
	auto(&o.InstallReserveBytes, 4<<20)
	auto(&o.FlushBatchBytes, 48<<20)
	auto(&o.FlushBatchRows, 131072)
	auto(&o.FlushOpenFiles, min(h.files, max(minOpenFiles, h.files/2)))
	for _, v := range []int{o.DecodeBytes, o.WriteQueueBytes, o.ActiveHeadBytes, o.FrozenHeadBytes, o.MemoryPartsBytes, o.RetiredBytes, o.MetadataBytes, o.FlushWorkBytes, o.BuildWorkBytes, o.InstallReserveBytes, o.FlushMetadataBytes} {
		if v <= 0 || v > t {
			return empty, fmt.Errorf("configured Geo memory limit %d must be positive and within memory-bytes %d", v, t)
		}
	}
	if o.BackgroundConcurrency < 1 || o.BackgroundConcurrency > o.MetadataBytes/1024 || o.FlushConcurrency < 1 || o.FlushConcurrency > o.BackgroundConcurrency || o.FlushPublishBatches < 1 {
		return empty, errors.New("invalid Geo background-concurrency, flush-concurrency or flush-publish-batches")
	}
	if o.FlushOpenFiles < minOpenFiles || o.FlushOpenFiles > h.files {
		return empty, fmt.Errorf("configured Geo flush-open-files must be between %d and %d", minOpenFiles, h.files)
	}
	if o.FlushMetadataBytes < 64<<10 || o.FlushWorkBytes < 256<<10 || o.FlushBatchBytes < 1 || o.FlushBatchRows < 1 || o.InputFragmentBytes < 1 || o.DecodeWaiters < 0 {
		return empty, errors.New("invalid Geo queue, disk workspace or flush batch configuration")
	}
	if o.BackgroundBytes == 0 {
		// Explicitly smaller workspaces are allowed. Saturate the automatic
		// ceiling at T without overflowing on user-supplied worker counts.
		accumulate := func(sum, n, bytes int) int {
			if bytes > 0 && n > (t-sum)/bytes {
				return t
			}
			return sum + n*bytes
		}
		w := accumulate(historyBytes+o.FlushMetadataBytes, o.BackgroundConcurrency, o.BuildWorkBytes)
		o.BackgroundBytes = accumulate(w, o.FlushConcurrency, max(0, o.FlushWorkBytes-o.BuildWorkBytes))
	}
	if o.BackgroundBytes < o.minWork() || o.BackgroundBytes > t {
		return empty, fmt.Errorf("configured Geo background-bytes must cover one flush, metadata and history (%d bytes) within memory-bytes", o.minWork())
	}
	auto(&o.ActiveBufferBytes, max(1, o.ActiveHeadBytes/16))
	if o.ActiveBufferBytes < 1 || o.ActiveBufferBytes > o.ActiveHeadBytes {
		return empty, errors.New("configured Geo active-buffer-bytes must fit active-head-bytes")
	}
	auto(&o.MemoryPartsTargetCount, 16)
	n, p := o.MemoryPartsTargetCount, o.MemoryPartsBytes
	if n < 1 || n > math.MaxInt/2 {
		return empty, errors.New("invalid Geo memory-parts-target-count")
	}
	auto(&o.MemoryPartsMaxCount, 2*n)
	auto(&o.MemoryMergeMaxInputs, 8)
	auto(&o.MemoryMergeSizeRatio, 4)
	auto(&o.MemoryPartsFlushBytes, max(1, p*3/4))
	if o.MemoryPartsMaxCount < n || o.MemoryMergeMaxInputs < 2 || o.MemoryMergeSizeRatio < 1 || o.MemoryPartsFlushBytes < 1 || o.MemoryPartsFlushBytes > p {
		return empty, errors.New("invalid Geo memory part count, merge settings or flush threshold")
	}
	base := max(1, p/2/n)
	if o.MemoryPartTargetBytes < 0 || o.MemoryPartTargetBytes > p {
		return empty, errors.New("invalid Geo memory-part-target-bytes")
	}
	suggested := o.MemoryPartTargetBytes
	if suggested == 0 {
		suggested = base
	}
	auto(&o.MemoryPartMaxBytes, min(p, 2*suggested))
	auto(&o.MemoryPartTargetBytes, min(o.MemoryPartMaxBytes, base))
	if o.MemoryPartMaxBytes < 1 || o.MemoryPartMaxBytes > p || o.MemoryPartTargetBytes > o.MemoryPartMaxBytes {
		return empty, errors.New("configured Geo part limits require target <= maximum <= memory-parts-bytes")
	}
	if o.Durability == "memory" {
		if o.WALWriters != 0 || o.WALBuffers != 0 || o.WALBufferBytes != 0 || o.WALInflightBytes != 0 || o.WALInflightGroups != 0 || o.WALSyncBytes != 0 || o.WALSyncBatches != 0 || o.WALSegmentBytes != 0 {
			return empty, errors.New("explicit Geo WAL options cannot be used with memory durability")
		}
	} else {
		auto(&o.WALWriters, 1)
		auto(&o.WALBuffers, 4)
		auto(&o.WALBufferBytes, 1<<20)
		auto(&o.WALInflightBytes, 4*u)
		auto(&o.WALInflightGroups, 8)
		auto(&o.WALSegmentBytes, 64<<20)
		if o.WALWriters < 1 || o.WALWriters > 2 || o.WALBuffers < o.WALWriters || o.WALBuffers%o.WALWriters != 0 || o.WALBuffers > o.MetadataBytes/512 || o.WALBufferBytes < 1 || o.WALBufferBytes > t/o.WALBuffers {
			return empty, errors.New("configured Geo wal-buffers must divide evenly across 1 or 2 writers and fit memory-bytes")
		}
		perLane := o.WALBuffers / o.WALWriters
		auto(&o.WALSyncBatches, perLane)
		auto(&o.WALSyncBytes, perLane*o.WALBufferBytes)
		if o.WALInflightGroups < 1 || o.WALInflightGroups > o.MetadataBytes/walSlotControlBytes || o.WALInflightBytes < 1 || o.WALInflightBytes > t || o.WALSyncBytes < 1 || o.WALSyncBatches < 1 || o.WALSegmentBytes < 1 {
			return empty, errors.New("invalid Geo WAL inflight, segment or sync limits")
		}
	}
	if o.MetadataBytes < o.controlBytes()+initialSeriesBytes {
		return empty, fmt.Errorf("configured Geo metadata-bytes cannot cover control tables (%d) and one series", o.controlBytes())
	}
	if o.minimumBytes() > t {
		return empty, fmt.Errorf("configured Geo memory-bytes %d below minimum for one complete flush and write (%d)", t, o.minimumBytes())
	}
	// Idle read mappings are optional. Reserve their control records
	// from the remaining metadata and total budgets, within the FD limit.
	spare := min(o.MetadataBytes-o.controlBytes()-initialSeriesBytes, t-o.minimumBytes())
	o.mappingSlots = min(maxMappingSlots, h.files/128, o.MetadataBytes/(256<<10), spare/mappingControlBytes)
	return o, nil
}
