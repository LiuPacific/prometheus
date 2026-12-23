// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/alecthomas/kingpin/v2"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/promql/parser"
)

type geoOptions struct {
	geoFlags
	enabled                 bool
	configFile, storagePath string
	store                   geo.StoreOptions
	initial                 geo.ReceiverOptions
}

func registerGeoOptions(app *kingpin.Application) *geoOptions {
	o := &geoOptions{}
	serverOnlyFlag(app, "web.enable-geo-receiver", "Enable Geo write, GeoQuery and Geo rule evaluation.").
		Default("false").BoolVar(&o.enabled)
	serverOnlyFlag(app, "geo.config.file", "Independent Geo receiver configuration file. Requires --web.enable-geo-receiver.").
		StringVar(&o.configFile)
	serverOnlyFlag(app, "storage.geo.path", "Independent data directory for the Geo receiver.").
		Default("geo-data/").StringVar(&o.storagePath)
	o.geoFlags = registerGeoFlags(app, &o.store)
	return o
}

func (o *geoOptions) check() error {
	if err := o.geoFlags.check(); err != nil {
		return err
	}
	if o.configFile != "" && !o.enabled {
		return errors.New("--geo.config.file requires --web.enable-geo-receiver")
	}
	return nil
}

func (o *geoOptions) preflight(native parser.Parser, opts parser.Options) (parser.Parser, error) {
	if !o.enabled {
		return native, nil
	}
	// Resolve after the CPU quota is applied so the flags API reports the
	// same limit as the store, even when decode_concurrency is overridden.
	if o.store.DecodeWaiters == 0 {
		o.store.DecodeWaiters = geo.DefaultStoreOptions().DecodeWaiters
	}
	var err error
	o.initial, _, err = geo.LoadReceiverConfig(o.configFile)
	if err != nil {
		return nil, err
	}
	return expr.NewRuleParser(opts), nil
}

type geoFlags struct {
	supplied map[string]*bool
	inputs   *geo.StoreOptions
	validate []func() error
}

func registerGeoFlags(app *kingpin.Application, o *geo.StoreOptions) geoFlags {
	g := geoFlags{supplied: make(map[string]*bool), inputs: o}
	flag := func(name, help string) *kingpin.FlagClause {
		v := new(bool)
		g.supplied[name] = v
		return serverOnlyFlag(app, "storage.geo."+name, help).IsSetByUser(v)
	}
	flag("durability", "Acknowledge after sync and publication (wal) or publication only (memory).").Default("wal").EnumVar(&o.Durability, "wal", "memory")
	flag("parallel-parts", "Publish immutable memory parts directly, in parallel with WAL preparation and sync. Disable to use active and frozen buffers.").Default("true").BoolVar(&o.ParallelParts)
	flag("series-pages", "Build time-ordered numeric pages on demand. With at least 256 MiB of Geo memory and no explicit cache setting, allow up to 20% for the reclaimable query cache. Disable this flag to keep caching off unless explicitly configured.").Default("true").BoolVar(&o.SeriesPages)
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
		switch name {
		case "group-wait":
			f.Default(geo.DefaultStoreOptions().GroupWait.String())
		case "decode-wait":
			f.Default(geo.DefaultStoreOptions().DecodeWait.String())
		}
		f.DurationVar(value)
		g.validate = append(g.validate, func() error {
			if *g.supplied[name] && (*value < 0 || *value == 0 && name != "group-wait") {
				return fmt.Errorf("invalid --storage.geo.%s duration", name)
			}
			return nil
		})
	}
	flag("memory-policy", "Adjust buffer targets from memory stalls (adaptive) or keep startup targets (fixed).").Default(geo.DefaultStoreOptions().MemoryPolicy).EnumVar(&o.MemoryPolicy, "adaptive", "fixed")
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
	number("decode-waiters", "Maximum requests waiting for a decoder, excluding active requests. Defaults to 128 times GOMAXPROCS at startup.", &o.DecodeWaiters)
	number("input-fragment-bytes", "Target input scheduling quantum in bytes (1 MiB for parallel parts in memory mode, 256 KiB otherwise).", &o.InputFragmentBytes)
	number("wal-writers", "Number of WAL writers (1 or 2).", &o.WALWriters)
	number("wal-buffers", "Initial and minimum number of physical WAL buffers across writers (default 4).", &o.WALBuffers)
	number("wal-max-buffers", "Maximum number of physical WAL buffers across writers. Defaults to four times the initial count, subject to byte limits.", &o.WALMaxBuffers)
	number("wal-buffers-bytes", "Total WAL buffer byte limit. Without an explicit buffer size, divided across wal-max-buffers if supplied or wal-buffers otherwise.", &o.WALBuffersBytes)
	number("wal-buffer-bytes", "Fixed size in bytes of each WAL encoding buffer (default 1 MiB unless a total is set).", &o.WALBufferBytes)
	number("wal-inflight-bytes", "Maximum bytes between WAL dispatch and query visibility.", &o.WALInflightBytes)
	number("wal-inflight-groups", "Maximum WAL groups awaiting sync or publication in frame mode (default 16). Ignored in page mode.", &o.WALInflightGroups)
	flag("wal-page-wait", "Single-writer WAL page delay from first frame dispatch (0 to 1s). Defaults to 3ms for a single WAL writer unless group-wait is set. A positive value replaces group-wait. Zero keeps frame batching.").DurationVar(&o.WALPageWait)
	g.validate = append(g.validate, func() error {
		if !*g.supplied["wal-page-wait"] && !*g.supplied["group-wait"] && o.Durability == "wal" && o.WALWriters <= 1 {
			o.WALPageWait = 3 * time.Millisecond
		}
		if o.WALPageWait < 0 || o.WALPageWait > time.Second {
			return errors.New("--storage.geo.wal-page-wait must be between 0 and 1s")
		}
		if *g.supplied["wal-page-wait"] && o.Durability != "wal" || o.WALPageWait > 0 && o.WALWriters > 1 {
			return errors.New("--storage.geo.wal-page-wait requires WAL durability and a single writer")
		}
		return nil
	})
	number("wal-sync-bytes", "Target bytes per WAL sync on one writer in frame mode. Ignored in page mode.", &o.WALSyncBytes)
	number("wal-sync-batches", "Maximum ready frames per WAL sync on one writer in frame mode. Ignored in page mode.", &o.WALSyncBatches)
	number("wal-segment-bytes", "Target WAL segment size in bytes across all writers.", &o.WALSegmentBytes)
	number("active-head-bytes", "Maximum bytes retained by published active write buffers.", &o.ActiveHeadBytes)
	number("frozen-head-bytes", "Maximum bytes retained by frozen buffers.", &o.FrozenHeadBytes)
	number("memory-parts-bytes", "Maximum bytes retained by all in-memory parts.", &o.MemoryPartsBytes)
	number("query-cache-bytes", "Maximum bytes for the on-demand column cache within the GeoStore budget. Overrides query-cache-percent. See series-pages for automatic settings.", &o.QueryCacheBytes)
	number("query-cache-percent", "Share of the GeoStore budget for the on-demand column cache, from 1 to 99. See series-pages for automatic settings.", &o.QueryCachePercent)
	number("recovery-bytes", "Limit on additional workspace for recovering the database.", &o.RecoveryBytes)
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
	duration("decode-wait", "Maximum wait for a decoder and, separately, for each fragment to enter the write queue.", &o.DecodeWait)
	duration("group-wait", "Maximum frame batching delay. Zero disables frame waiting. Ignored when wal-page-wait is positive.", &o.GroupWait)
	duration("active-max-age", "Target maximum residence time in active write buffers.", &o.ActiveMaxAge)
	duration("flush-interval", "Target maximum age from first publication to disk flush scheduling.", &o.FlushInterval)
	for _, name := range slices.Sorted(maps.Keys(o.StageBudgets())) {
		q := new(geo.StageQuota)
		number(name+"-min-bytes", "Guaranteed capacity for "+name+" in bytes. Overrides the corresponding minimum percentage.", &q.MinBytes)
		flag(name+"-min-percent", "Guaranteed capacity for "+name+" as a percentage of the GeoStore budget (0.01 to 100).").StringVar(&q.MinPercent)
		if name != "query-cache" {
			flag(name+"-percent", "Maximum capacity for "+name+" as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value.").StringVar(&q.Percent)
		}
		g.validate = append(g.validate, func() error {
			if *g.supplied[name+"-min-percent"] && q.MinPercent == "" {
				return fmt.Errorf("--storage.geo.%s-min-percent cannot be empty", name)
			}
			if name != "query-cache" && *g.supplied[name+"-percent"] && q.Percent == "" {
				return fmt.Errorf("--storage.geo.%s-percent cannot be empty", name)
			}
			if *q != (geo.StageQuota{}) {
				if o.StageQuotas == nil {
					o.StageQuotas = make(map[string]geo.StageQuota)
				}
				o.StageQuotas[name] = *q
			}
			return nil
		})
	}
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
		"parallel-parts":            o.ParallelParts,
		"series-pages":              o.SeriesPages,
		"memory-policy":             o.MemoryPolicy,
		"recovery-bytes":            o.RecoveryBytes,
		"wal-buffers-bytes":         o.WALBuffersBytes,
		"memory-bytes":              o.MemoryBytes,
		"memory-percent":            o.MemoryPercent,
		"memory-base":               o.MemoryBase,
		"decode-bytes":              o.DecodeBytes,
		"write-queue-bytes":         o.WriteQueueBytes,
		"decode-waiters":            o.DecodeWaiters,
		"input-fragment-bytes":      o.InputFragmentBytes,
		"wal-writers":               o.WALWriters,
		"wal-buffers":               o.WALBuffers,
		"wal-max-buffers":           o.WALMaxBuffers,
		"wal-buffer-bytes":          o.WALBufferBytes,
		"wal-inflight-bytes":        o.WALInflightBytes,
		"wal-inflight-groups":       o.WALInflightGroups,
		"wal-page-wait":             o.WALPageWait,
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
	for name, budget := range o.StageBudgets() {
		values[name+"-min-bytes"] = budget.Minimum
	}
	for name, v := range values {
		if !*g.supplied[name] {
			values[name] = fmt.Sprintf("%v (auto)", v)
		}
	}
	if o.WALPageWait > 0 {
		values["group-wait"] = "0s (overridden by wal-page-wait)"
		for _, name := range []string{"wal-inflight-groups", "wal-sync-batches", "wal-sync-bytes"} {
			values[name] = "page mode ignores " + name
		}
	}
	if o.MemoryPercent == 0 {
		values["memory-percent"] = fmt.Sprintf("%d (overridden by memory-bytes)", g.inputs.MemoryPercent)
	}
	values["system-memory-bytes"] = o.MemoryBaseBytes()
	values["system-memory-source"] = o.MemoryBaseSource()
	if o.QueryCacheBytes == 0 {
		values["query-cache-bytes"] = "disabled"
		values["query-cache-percent"] = "disabled"
	} else if o.QueryCachePercent == 0 {
		values["query-cache-percent"] = fmt.Sprintf("%d (overridden by query-cache-bytes)", g.inputs.QueryCachePercent)
	}
	for name, budget := range o.StageBudgets() {
		values[name+"-initial-bytes"] = budget.Initial
		if budget.Limit == 0 {
			values[name+"-bytes"] = "disabled"
			values[name+"-min-bytes"] = "disabled"
			continue
		}
		for _, suffix := range []string{"", "-min"} {
			key := name + suffix
			if !*g.supplied[key+"-percent"] {
				continue
			}
			q := o.StageQuotas[name]
			percent := q.Percent
			if suffix == "-min" {
				percent = q.MinPercent
			} else if name == "query-cache" {
				percent = strconv.Itoa(g.inputs.QueryCachePercent)
			}
			if *g.supplied[key+"-bytes"] {
				values[key+"-percent"] = percent + " (overridden by " + key + "-bytes)"
			} else {
				values[key+"-percent"] = percent
				if suffix == "" {
					values[key+"-bytes"] = budget.Limit
				} else {
					values[key+"-bytes"] = budget.Minimum
				}
			}
		}
	}
	values["minimum-bytes"] = o.MinimumBytes()
	values["online-minimum-bytes"] = o.OnlineMinimumBytes()
	values["recovery-minimum-bytes"] = o.RecoveryMinimumBytes()
	values["progress-bytes"] = o.ProgressBytes()
	return values
}
