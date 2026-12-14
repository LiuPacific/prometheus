// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/alecthomas/kingpin/v2"

	"github.com/prometheus/prometheus/geo"
)

type geoFlags struct {
	supplied map[string]*bool
	validate []func() error
}

func registerGeoFlags(app *kingpin.Application, o *geo.StoreOptions) geoFlags {
	g := geoFlags{supplied: make(map[string]*bool)}
	flag := func(name, help string) *kingpin.FlagClause {
		v := new(bool)
		g.supplied[name] = v
		return serverOnlyFlag(app, "storage.geo."+name, help).IsSetByUser(v)
	}
	flag("durability", "Acknowledge after sync and publication (wal) or publication only (memory).").Default("wal").EnumVar(&o.Durability, "wal", "memory")
	number := func(name, help string, value *int) {
		flag(name, help).IntVar(value)
		g.validate = append(g.validate, func() error {
			if *g.supplied[name] && *value <= 0 {
				return fmt.Errorf("--storage.geo.%s must be positive", name)
			}
			return nil
		})
	}
	duration := func(name, help string, value *time.Duration) {
		f := flag(name, help)
		if name == "group-wait" {
			f.Default(geo.DefaultStoreOptions().GroupWait.String())
		}
		f.DurationVar(value)
		g.validate = append(g.validate, func() error {
			if *g.supplied[name] && (*value < 0 || *value == 0 && name != "group-wait") {
				return fmt.Errorf("invalid --storage.geo.%s duration", name)
			}
			return nil
		})
	}
	number("memory-bytes", "Fixed GeoStore budget in bytes. Overrides --storage.geo.memory-percent.", &o.MemoryBytes)
	flag("memory-base", "Use estimated available memory at startup or the machine/container capacity as the percentage base.").Default(geo.DefaultStoreOptions().MemoryBase).EnumVar(&o.MemoryBase, "available", "capacity")
	flag("memory-percent", "GeoStore share of the selected memory base at startup (1 to 99). Ignored with --storage.geo.memory-bytes.").Default(strconv.Itoa(geo.DefaultStoreOptions().MemoryPercent)).IntVar(&o.MemoryPercent)
	g.validate = append(g.validate, func() error {
		if o.MemoryPercent < 1 || o.MemoryPercent > 99 {
			return errors.New("--storage.geo.memory-percent must be between 1 and 99")
		}
		return nil
	})
	number("decode-bytes", "Maximum retained bytes for decoding and decoded input awaiting transfer.", &o.DecodeBytes)
	number("write-queue-bytes", "Maximum bytes held by the Geo write queue.", &o.WriteQueueBytes)
	number("decode-waiters", "Maximum requests waiting for a decoder. Defaults to four per decoder.", &o.DecodeWaiters)
	number("input-fragment-bytes", "Target input scheduling quantum in bytes.", &o.InputFragmentBytes)
	number("wal-writers", "Number of WAL writers (1 or 2).", &o.WALWriters)
	number("wal-buffers", "Total number of physical WAL buffers divided evenly across writers.", &o.WALBuffers)
	number("wal-buffer-bytes", "Size of each WAL encoding buffer in bytes.", &o.WALBufferBytes)
	number("wal-inflight-bytes", "Maximum bytes between WAL dispatch and query visibility.", &o.WALInflightBytes)
	number("wal-inflight-groups", "Maximum WAL groups awaiting sync or publication.", &o.WALInflightGroups)
	number("wal-sync-bytes", "Target bytes per WAL sync on one writer.", &o.WALSyncBytes)
	number("wal-sync-batches", "Maximum ready batches per WAL sync on one writer.", &o.WALSyncBatches)
	number("wal-segment-bytes", "Target WAL segment size in bytes across all writers.", &o.WALSegmentBytes)
	number("active-head-bytes", "Maximum bytes retained by published active write buffers.", &o.ActiveHeadBytes)
	number("frozen-head-bytes", "Maximum bytes retained by frozen buffers.", &o.FrozenHeadBytes)
	number("memory-parts-bytes", "Maximum bytes retained by all in-memory parts.", &o.MemoryPartsBytes)
	number("query-cache-bytes", "Maximum bytes for recent query pages within the GeoStore budget. Overrides query-cache-percent. Disabled by default.", &o.QueryCacheBytes)
	number("query-cache-percent", "Share of the GeoStore budget for recent query pages, from 1 to 99. Disabled by default.", &o.QueryCachePercent)
	number("retired-bytes", "Maximum retired and potentially retired bytes held by queries.", &o.RetiredBytes)
	number("metadata-bytes", "Byte limit for series definitions, caches and control structures.", &o.MetadataBytes)
	number("background-bytes", "Total workspace limit for Geo background tasks.", &o.BackgroundBytes)
	number("build-work-bytes", "Target workspace per in-memory build or merge in bytes.", &o.BuildWorkBytes)
	number("install-reserve-bytes", "Progress reserve for installing new read sources in bytes.", &o.InstallReserveBytes)
	number("active-buffer-bytes", "Target bytes for a single shared active buffer.", &o.ActiveBufferBytes)
	number("memory-part-target-bytes", "Target bytes per in-memory part.", &o.MemoryPartTargetBytes)
	number("memory-part-max-bytes", "Maximum bytes per in-memory part including shared pages.", &o.MemoryPartMaxBytes)
	number("memory-parts-target-count", "Target number of in-memory parts.", &o.MemoryPartsTargetCount)
	number("memory-parts-max-count", "Maximum number of installed and pending in-memory parts.", &o.MemoryPartsMaxCount)
	number("memory-merge-max-inputs", "Maximum inputs per in-memory merge.", &o.MemoryMergeMaxInputs)
	number("memory-merge-size-ratio", "Maximum ratio of largest to smallest merge input.", &o.MemoryMergeSizeRatio)
	number("memory-parts-flush-bytes", "Start selecting parts for disk flush at this many resident bytes.", &o.MemoryPartsFlushBytes)
	number("flush-batch-bytes", "Source payload target in bytes per flush batch.", &o.FlushBatchBytes)
	number("flush-batch-rows", "Maximum observations in a regular flush batch.", &o.FlushBatchRows)
	number("flush-work-bytes", "Workspace limit per disk builder in bytes.", &o.FlushWorkBytes)
	number("flush-concurrency", "Maximum simultaneous disk builds.", &o.FlushConcurrency)
	number("flush-publish-batches", "Maximum ready batches in one durable publication.", &o.FlushPublishBatches)
	number("background-concurrency", "Maximum concurrent Geo background tasks.", &o.BackgroundConcurrency)
	number("flush-metadata-bytes", "Byte limit for pending disk batches and publication metadata.", &o.FlushMetadataBytes)
	number("flush-open-files", "Maximum open files for Geo background work.", &o.FlushOpenFiles)
	duration("decode-wait", "Maximum time to wait for an available decoder.", &o.DecodeWait)
	duration("group-wait", "Maximum active batching delay. Zero disables waiting.", &o.GroupWait)
	duration("active-max-age", "Target maximum residence time in active write buffers.", &o.ActiveMaxAge)
	duration("flush-interval", "Target maximum age from first publication to disk flush scheduling.", &o.FlushInterval)
	return g
}

func (g geoFlags) check() error {
	for _, f := range g.validate {
		if err := f(); err != nil {
			return err
		}
	}
	return nil
}

// Describe the resolved values and which of them came from explicit flags.
func (g geoFlags) effective(o geo.StoreOptions) map[string]any {
	values := map[string]any{
		"durability":                o.Durability,
		"memory-bytes":              o.MemoryBytes,
		"memory-percent":            o.MemoryPercent,
		"memory-base":               o.MemoryBase,
		"decode-bytes":              o.DecodeBytes,
		"write-queue-bytes":         o.WriteQueueBytes,
		"decode-waiters":            o.DecodeWaiters,
		"input-fragment-bytes":      o.InputFragmentBytes,
		"wal-writers":               o.WALWriters,
		"wal-buffers":               o.WALBuffers,
		"wal-buffer-bytes":          o.WALBufferBytes,
		"wal-inflight-bytes":        o.WALInflightBytes,
		"wal-inflight-groups":       o.WALInflightGroups,
		"wal-sync-bytes":            o.WALSyncBytes,
		"wal-sync-batches":          o.WALSyncBatches,
		"wal-segment-bytes":         o.WALSegmentBytes,
		"active-head-bytes":         o.ActiveHeadBytes,
		"frozen-head-bytes":         o.FrozenHeadBytes,
		"memory-parts-bytes":        o.MemoryPartsBytes,
		"query-cache-bytes":         o.QueryCacheBytes,
		"query-cache-percent":       o.QueryCachePercent,
		"retired-bytes":             o.RetiredBytes,
		"metadata-bytes":            o.MetadataBytes,
		"background-bytes":          o.BackgroundBytes,
		"build-work-bytes":          o.BuildWorkBytes,
		"install-reserve-bytes":     o.InstallReserveBytes,
		"active-buffer-bytes":       o.ActiveBufferBytes,
		"memory-part-target-bytes":  o.MemoryPartTargetBytes,
		"memory-part-max-bytes":     o.MemoryPartMaxBytes,
		"memory-parts-target-count": o.MemoryPartsTargetCount,
		"memory-parts-max-count":    o.MemoryPartsMaxCount,
		"memory-merge-max-inputs":   o.MemoryMergeMaxInputs,
		"memory-merge-size-ratio":   o.MemoryMergeSizeRatio,
		"memory-parts-flush-bytes":  o.MemoryPartsFlushBytes,
		"flush-batch-bytes":         o.FlushBatchBytes,
		"flush-batch-rows":          o.FlushBatchRows,
		"flush-work-bytes":          o.FlushWorkBytes,
		"flush-concurrency":         o.FlushConcurrency,
		"flush-publish-batches":     o.FlushPublishBatches,
		"background-concurrency":    o.BackgroundConcurrency,
		"flush-metadata-bytes":      o.FlushMetadataBytes,
		"flush-open-files":          o.FlushOpenFiles,
		"decode-wait":               o.DecodeWait,
		"group-wait":                o.GroupWait,
		"active-max-age":            o.ActiveMaxAge,
		"flush-interval":            o.FlushInterval,
	}
	for name, v := range values {
		if !*g.supplied[name] {
			values[name] = fmt.Sprintf("%v (auto)", v)
		}
	}
	if o.MemoryPercent == 0 {
		values["memory-percent"] = "disabled by memory-bytes"
	}
	values["system-memory-bytes"] = o.MemoryBaseBytes()
	values["system-memory-source"] = o.MemoryBaseSource()
	if o.QueryCacheBytes == 0 {
		values["query-cache-bytes"] = "disabled"
		values["query-cache-percent"] = "disabled"
	} else if o.QueryCachePercent == 0 {
		values["query-cache-percent"] = "disabled by query-cache-bytes"
	}
	values["minimum-bytes"] = o.MinimumBytes()
	return values
}
