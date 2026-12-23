// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"runtime"
	"syscall"
	"time"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/prometheus/client_golang/prometheus"
)

// StoreOptions configures independent limits. Omitted limits are derived once
// at open. A zero GroupWait requests immediate dispatch of ready input.
type StoreOptions struct {
	// ParallelParts builds immutable parts directly from admitted input.
	// The command-line server enables it by default. The zero value
	// preserves the append-buffer path for callers of the Go API.
	ParallelParts bool
	// SeriesPages permits on-demand, time-ordered pages within the
	// query cache. With no explicit cache limit and at least 256 MiB
	// of Geo memory, enable a reclaimable cache capped at 20%.
	SeriesPages bool
	// MemoryPolicy controls target changes. Defaults to adaptive.
	MemoryPolicy string
	// StageQuotas is keyed by StageBudgets names, for example "write-queue".
	StageQuotas map[string]StageQuota
	// WALBuffersBytes limits the sum of physical WAL buffers. Settings
	// reports the usable limit in complete rounds across all writers.
	WALBuffersBytes int
	// RecoveryBytes limits the additional workspace during recovery.
	RecoveryBytes                                                  int
	floors, goals, limits                                          [stageCount]int
	autoActiveBuffer, autoPartTarget, autoPartFlush, autoBuildWork bool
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
	// WALBuffers is the initial and minimum count across all writers.
	WALBuffers int
	// WALMaxBuffers caps the physical block count, including WALBuffers.
	// The adaptive policy may allocate complete rounds of one per writer.
	WALMaxBuffers int
	// WALBufferBytes is fixed for the lifetime of the store.
	WALBufferBytes int
	// WALPageWait enables single-writer WAL page batching when positive.
	// The only batching timer then runs from dispatch of the first frame
	// on a page. Zero keeps the frame path.
	WALPageWait      time.Duration
	WALInflightBytes int
	// Page mode ignores the frame limits below. Their resolved values
	// reflect the physical page pool for compatibility.
	WALInflightGroups int
	WALSyncBytes      int
	WALSyncBatches    int
	WALSegmentBytes   int
	ActiveHeadBytes   int
	FrozenHeadBytes   int
	MemoryPartsBytes  int
	// QueryCacheBytes bounds the on-demand cache of decoded archival columns.
	// Zero uses QueryCachePercent, then the SeriesPages default.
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
	return StoreOptions{
		MemoryPolicy: "adaptive", Durability: "wal", GroupWait: time.Millisecond,
		MemoryPercent: defaultMemoryPercent, MemoryBase: "available",
		DecodeWaiters: defaultDecodeWaiters(), DecodeWait: defaultDecodeWait,
	}
}

func defaultDecodeWaiters() int {
	return 128 * runtime.GOMAXPROCS(0)
}

const (
	defaultMemoryPercent  = 60
	defaultDecodeWait     = 200 * time.Millisecond
	quotaControlBytes     = 32 << 10
	historyScratchBytes   = 64 << 10
	historyBytes          = historyWorkers * historyScratchBytes
	progressBytes         = 1 << 20
	minimumInputBytes     = 64 << 10
	initialSeriesBytes    = 1024
	minOpenFiles          = 16
	walBufferControlBytes = 512
	walPageControlBytes   = 512
)

// Settings returns the resolved startup configuration.
func (s *Store) Settings() StoreOptions {
	opts := s.opts
	opts.Registerer = nil
	opts.StageQuotas = maps.Clone(opts.StageQuotas)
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

// A run of synced pages can return several descriptor blocks together.
// Reserve up to four additional MiB in J without enlarging the hash table
// or individual buffers. At small budgets keep the original reservation.
func (o StoreOptions) walRowExtra() int {
	if o.ParallelParts && o.Durability == "wal" && o.MemoryBytes >= 1<<30 {
		return min(4, o.MetadataBytes/(64<<20)) << 20
	}
	return 0
}

func (o StoreOptions) controlBytes() int {
	// Coordinator, fixed maps, bounded worker channels and completion slots.
	scheduling := o.WALInflightGroups * walSlotControlBytes
	if o.WALPageWait > 0 {
		// Reserve page descriptors independently of their payload buffers.
		// Each frame pays for its own metadata at admission.
		scheduling = o.WALMaxBuffers * walPageControlBytes
	}
	return scheduling + (64 << 10) + quotaControlBytes + requestBytes + o.groupCache() + o.walRowExtra() + o.BackgroundConcurrency*1024 + o.WALMaxBuffers*walBufferControlBytes + o.mappingSlots*mappingControlBytes
}

func (o StoreOptions) minWork() int {
	return historyBytes + o.FlushMetadataBytes + o.FlushWorkBytes
}

func (o StoreOptions) minimumBytes() int {
	return max(o.onlineMinimum(), o.RecoveryMinimumBytes())
}

func (o StoreOptions) resolve(h hostLimits) (StoreOptions, error) {
	var empty StoreOptions
	if o.Durability == "" {
		o.Durability = "wal"
	}
	if o.Durability != "wal" && o.Durability != "memory" {
		return empty, fmt.Errorf("unknown Geo durability %q", o.Durability)
	}
	if o.WALPageWait < 0 || o.WALPageWait > time.Second {
		return empty, errors.New("configured Geo wal-page-wait must be between 0 and 1s")
	}
	if o.WALPageWait > 0 && (o.Durability != "wal" || o.WALWriters != 0 && o.WALWriters != 1) {
		return empty, errors.New("configured Geo wal-page-wait requires WAL durability and a single writer")
	}
	if o.GroupWait < 0 || o.DecodeWait < 0 || o.ActiveMaxAge < 0 || o.FlushInterval < 0 {
		return empty, errors.New("negative Geo duration")
	}
	if o.WALPageWait > 0 {
		// Frame assembly drains its finite input snapshot without waiting
		// for more rows. The page encoder owns the single batching deadline.
		o.GroupWait = 0
	}
	if o.DecodeWaiters == 0 {
		o.DecodeWaiters = defaultDecodeWaiters()
	}
	if o.DecodeWait == 0 {
		o.DecodeWait = defaultDecodeWait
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
	if o.SeriesPages && o.QueryCacheBytes == 0 && o.QueryCachePercent == 0 && t >= 256<<20 {
		o.QueryCachePercent = 20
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
	if o.QueryCacheBytes > 0 && o.QueryCacheBytes < max(256<<10, cacheDirectoryBytes(o.QueryCacheBytes)+1024) {
		return empty, fmt.Errorf("configured Geo query-cache-bytes %d cannot hold the directory and a column (minimum %d)", o.QueryCacheBytes, max(256<<10, cacheDirectoryBytes(o.QueryCacheBytes)+1024))
	}
	if err := o.resolveQuotaInputs(); err != nil {
		return empty, err
	}
	o.autoActiveBuffer = o.ActiveBufferBytes == 0
	o.autoPartTarget = o.MemoryPartTargetBytes == 0
	o.autoPartFlush = o.MemoryPartsFlushBytes == 0
	o.autoBuildWork = o.BuildWorkBytes == 0
	auto(&o.RecoveryBytes, t)
	u := t / 32
	auto(&o.DecodeBytes, 16*u)
	auto(&o.WriteQueueBytes, 16*u)
	auto(&o.ActiveHeadBytes, 8*u)
	auto(&o.FrozenHeadBytes, 12*u)
	auto(&o.MemoryPartsBytes, 16*u)
	auto(&o.RetiredBytes, 2*u)
	auto(&o.MetadataBytes, 8*u)
	if o.ParallelParts && o.Durability == "memory" {
		// No physical WAL page bounds these groups. A fixed 1 MiB
		// quantum keeps scans together when part slots are occupied by
		// a disk sync. The queue and install limits can still cut it.
		auto(&o.InputFragmentBytes, 1<<20)
	}
	auto(&o.InputFragmentBytes, 256<<10)
	largeParts := o.ParallelParts && t >= 1<<30 && o.MemoryPartsBytes >= 384<<20
	if largeParts {
		// Two disk jobs (including a directory sync) may be blocked
		// together. Admit one more bounded workspace so that the L0
		// merge can still release slots. Keep at most two disk builders.
		auto(&o.BackgroundConcurrency, 3)
	}
	auto(&o.BackgroundConcurrency, 2)
	auto(&o.FlushConcurrency, min(2, o.BackgroundConcurrency))
	auto(&o.FlushPublishBatches, 2)
	auto(&o.FlushMetadataBytes, 1<<20)
	auto(&o.FlushWorkBytes, 16<<20)
	auto(&o.BuildWorkBytes, 4<<20)
	auto(&o.InstallReserveBytes, 4<<20)
	if largeParts {
		// Byte-heavy scans hit the payload limit much earlier than
		// points hit the row limit. Amortize directory and data syncs
		// when P can hold several such batches. Smaller budgets and
		// explicit limits retain their existing bounds.
		auto(&o.FlushBatchBytes, 96<<20)
		auto(&o.MemoryMergeMaxInputs, 16)
	}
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
	if o.ParallelParts {
		auto(&o.MemoryPartsTargetCount, 64)
		auto(&o.MemoryMergeSizeRatio, 16)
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
	auto(&o.MemoryPartMaxBytes, min(p, max(minimumPointPayload+partIndexSize(1, 1, 1), 2*suggested)))
	auto(&o.MemoryPartTargetBytes, min(o.MemoryPartMaxBytes, base))
	if o.MemoryPartMaxBytes < 1 || o.MemoryPartMaxBytes > p || o.MemoryPartTargetBytes > o.MemoryPartMaxBytes {
		return empty, errors.New("configured Geo part limits require target <= maximum <= memory-parts-bytes")
	}
	if o.Durability == "memory" {
		if o.WALBuffersBytes != 0 || o.WALWriters != 0 || o.WALBuffers != 0 || o.WALMaxBuffers != 0 || o.WALBufferBytes != 0 || o.WALInflightBytes != 0 || o.WALInflightGroups != 0 || o.WALSyncBytes != 0 || o.WALSyncBatches != 0 || o.WALSegmentBytes != 0 {
			return empty, errors.New("explicit Geo WAL options cannot be used with memory durability")
		}
	} else {
		auto(&o.WALWriters, 1)
		auto(&o.WALBuffers, 4)
		if o.WALWriters < 1 || o.WALWriters > 2 || o.WALBuffers < o.WALWriters || o.WALBuffers%o.WALWriters != 0 || o.WALBuffers > o.MetadataBytes/walBufferControlBytes {
			return empty, errors.New("configured Geo wal-buffers must divide evenly across 1 or 2 writers and fit metadata-bytes")
		}
		if o.WALMaxBuffers != 0 && (o.WALMaxBuffers < o.WALBuffers || o.WALMaxBuffers%o.WALWriters != 0 || o.WALMaxBuffers > o.MetadataBytes/walBufferControlBytes) {
			return empty, errors.New("configured Geo wal-max-buffers must cover wal-buffers, divide evenly across writers and fit metadata-bytes")
		}
		if o.WALBufferBytes == 0 && o.WALBuffersBytes > 0 {
			// Preserve the previous split of a total-only configuration.
			o.WALBufferBytes = o.WALBuffersBytes / max(o.WALBuffers, o.WALMaxBuffers)
		} else {
			auto(&o.WALBufferBytes, 1<<20)
		}
		auto(&o.WALInflightBytes, 4*u)
		auto(&o.WALSegmentBytes, 64<<20)
		if o.WALBufferBytes < 1 || o.WALBufferBytes > t/o.WALBuffers {
			return empty, errors.New("configured Geo wal-buffer-bytes must be positive and initial buffers must fit memory-bytes")
		}
		if o.WALBuffersBytes != 0 && o.WALBuffers*o.WALBufferBytes > o.WALBuffersBytes {
			return empty, fmt.Errorf("configured Geo wal-buffers-bytes %d below physical buffers %d (short by %d bytes)", o.WALBuffersBytes, o.WALBuffers*o.WALBufferBytes, o.WALBuffers*o.WALBufferBytes-o.WALBuffersBytes)
		}
		// Charge the maximum control array at open. Only complete payload
		// blocks allocated at runtime count against the elastic quota.
		maxBlocks := min(t/o.WALBufferBytes, o.MetadataBytes/walBufferControlBytes)
		if o.WALBuffersBytes != 0 {
			maxBlocks = min(maxBlocks, o.WALBuffersBytes/o.WALBufferBytes)
		}
		maxBlocks -= maxBlocks % o.WALWriters
		if o.WALMaxBuffers > maxBlocks {
			return empty, fmt.Errorf("configured Geo wal-max-buffers %d exceeds the capacity of %d whole buffers", o.WALMaxBuffers, maxBlocks)
		}
		auto(&o.WALMaxBuffers, min(4*o.WALBuffers, maxBlocks))
		o.WALBuffersBytes = o.WALMaxBuffers * o.WALBufferBytes
		if o.WALPageWait > 0 {
			if o.WALInflightGroups < 0 || o.WALSyncBatches < 0 || o.WALSyncBytes < 0 {
				return empty, errors.New("negative Geo WAL inflight or sync limits")
			}
			// Keep a valid segment header without constraining the number
			// of frames that can share a page or a sync.
			o.WALInflightGroups = o.WALMaxBuffers
			o.WALSyncBatches = o.WALMaxBuffers
			o.WALSyncBytes = o.WALBuffersBytes
		} else {
			auto(&o.WALInflightGroups, 16)
			perLane := o.WALBuffers / o.WALWriters
			auto(&o.WALSyncBatches, perLane)
			auto(&o.WALSyncBytes, perLane*o.WALBufferBytes)
		}
		if o.WALInflightGroups < 1 || o.WALInflightGroups > o.MetadataBytes/walSlotControlBytes || o.WALInflightBytes < 1 || o.WALInflightBytes > t || o.WALSyncBytes < 1 || o.WALSyncBatches < 1 || o.WALSegmentBytes < 1 {
			return empty, errors.New("invalid Geo WAL inflight, segment or sync limits")
		}
	}
	if o.ParallelParts {
		// There is no append or freeze stage. In particular, do not
		// withhold their floors from the visible read sources.
		o.ActiveHeadBytes, o.FrozenHeadBytes, o.ActiveBufferBytes = 0, 0, 0
		o.autoActiveBuffer = false
		o.floors[activeStage], o.floors[frozenStage] = 0, 0
	}
	if err := o.resolveQuotas(h.files); err != nil {
		return empty, err
	}
	return o, nil
}
