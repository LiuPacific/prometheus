---
title: prometheus
---

The Prometheus monitoring server


## Flags

| Flag | Description | Default |
| --- | --- | --- |
| <code class="text-nowrap">-h</code>, <code class="text-nowrap">--help</code> | Show context-sensitive help (also try --help-long and --help-man). |  |
| <code class="text-nowrap">--version</code> | Show application version. |  |
| <code class="text-nowrap">--config.file</code> | Prometheus configuration file path. | `prometheus.yml` |
| <code class="text-nowrap">--config.auto-reload</code> | Enable automatic configuration file reloading. See also --config.auto-reload-interval. | `false` |
| <code class="text-nowrap">--config.auto-reload-interval</code> | Specifies the interval for checking and automatically reloading the Prometheus configuration file upon detecting changes. Only used when --config.auto-reload is set. | `30s` |
| <code class="text-nowrap">--web.listen-address</code> <code class="text-nowrap">...</code> | Address to listen on for UI, API, and telemetry. Can be repeated. | `0.0.0.0:9090` |
| <code class="text-nowrap">--auto-gomaxprocs</code> | Automatically set GOMAXPROCS to match Linux container CPU quota | `true` |
| <code class="text-nowrap">--auto-gomemlimit</code> | Automatically set GOMEMLIMIT to match Linux container or system memory limit | `true` |
| <code class="text-nowrap">--auto-gomemlimit.ratio</code> | The ratio of reserved GOMEMLIMIT memory to the detected maximum container or system memory | `0.9` |
| <code class="text-nowrap">--auto-gomemlimit.refresh-interval</code> | Interval at which to re-detect the container or system memory limit and update GOMEMLIMIT accordingly. Useful when the limit can change at runtime, e.g. with a Vertical Pod Autoscaler. Set to 0 to detect the limit only once at startup. Note that a downward change in the limit can cause a temporary increase in garbage collection activity. Only used when --auto-gomemlimit is set. | `0s` |
| <code class="text-nowrap">--web.config.file</code> | [EXPERIMENTAL] Path to configuration file that can enable TLS or authentication. |  |
| <code class="text-nowrap">--web.read-timeout</code> | Maximum duration before timing out read of the request, and closing idle connections. | `5m` |
| <code class="text-nowrap">--web.max-connections</code> | Maximum number of simultaneous connections across all listeners. | `512` |
| <code class="text-nowrap">--web.max-notifications-subscribers</code> | Limits the maximum number of subscribers that can concurrently receive live notifications. If the limit is reached, new subscription requests will be denied until existing connections close. | `16` |
| <code class="text-nowrap">--web.external-url</code> | The URL under which Prometheus is externally reachable (for example, if Prometheus is served via a reverse proxy). Used for generating relative and absolute links back to Prometheus itself. If the URL has a path portion, it will be used to prefix all HTTP endpoints served by Prometheus. If omitted, relevant URL components will be derived automatically. |  |
| <code class="text-nowrap">--web.route-prefix</code> | Prefix for the internal routes of web endpoints. Defaults to path of --web.external-url. |  |
| <code class="text-nowrap">--web.user-assets</code> | Path to static asset directory, available at /user. |  |
| <code class="text-nowrap">--web.enable-lifecycle</code> | Enable shutdown and reload via HTTP request. | `false` |
| <code class="text-nowrap">--web.enable-admin-api</code> | Enable API endpoints for admin control actions. | `false` |
| <code class="text-nowrap">--web.enable-remote-write-receiver</code> | Enable API endpoint accepting remote write requests. | `false` |
| <code class="text-nowrap">--web.remote-write-receiver.accepted-protobuf-messages</code> | List of the remote write protobuf messages to accept when receiving the remote writes. Supported values: prometheus.WriteRequest, io.prometheus.write.v2.Request | `prometheus.WriteRequest` |
| <code class="text-nowrap">--web.enable-otlp-receiver</code> | Enable API endpoint accepting OTLP write requests. | `false` |
| <code class="text-nowrap">--web.console.templates</code> | Path to the console template directory, available at /consoles. | `consoles` |
| <code class="text-nowrap">--web.console.libraries</code> | Path to the console library directory. | `console_libraries` |
| <code class="text-nowrap">--web.page-title</code> | Document title of Prometheus instance. | `Prometheus Time Series Collection and Processing Server` |
| <code class="text-nowrap">--web.cors.origin</code> | Regex for CORS origin. It is fully anchored. Example: 'https?://(domain1\|domain2)\.com' | `.*` |
| <code class="text-nowrap">--storage.tsdb.path</code> | Base path for metrics storage. Use with server mode only. | `data/` |
| <code class="text-nowrap">--web.enable-geo-receiver</code> | Enable Geo write, GeoQuery and Geo rule evaluation. Use with server mode only. | `false` |
| <code class="text-nowrap">--geo.config.file</code> | Independent Geo receiver configuration file. Requires --web.enable-geo-receiver. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.path</code> | Independent data directory for the Geo receiver. Use with server mode only. | `geo-data/` |
| <code class="text-nowrap">--storage.geo.durability</code> | Acknowledge after sync and publication (wal) or publication only (memory). Use with server mode only. | `wal` |
| <code class="text-nowrap">--storage.geo.parallel-parts</code> | Publish immutable memory parts directly, in parallel with WAL preparation and sync. Disable to use active and frozen buffers. Use with server mode only. | `true` |
| <code class="text-nowrap">--storage.geo.series-pages</code> | Build time-ordered numeric pages on demand. With at least 256 MiB of Geo memory and no explicit cache setting, allow up to 20% for the reclaimable query cache. Disable this flag to keep caching off unless explicitly configured. Use with server mode only. | `true` |
| <code class="text-nowrap">--storage.geo.memory-policy</code> | Adjust buffer targets from memory stalls (adaptive) or keep startup targets (fixed). Use with server mode only. | `adaptive` |
| <code class="text-nowrap">--storage.geo.memory-bytes</code> | Fixed GeoStore budget in bytes. Overrides --storage.geo.memory-percent. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-base</code> | Use estimated available memory at startup or the machine/container capacity as the percentage base. Use with server mode only. | `available` |
| <code class="text-nowrap">--storage.geo.memory-percent</code> | GeoStore share of the selected memory base at startup (1 to 99). Ignored with --storage.geo.memory-bytes. Use with server mode only. | `60` |
| <code class="text-nowrap">--storage.geo.decode-bytes</code> | Maximum retained bytes for decoding and decoded input awaiting transfer. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.write-queue-bytes</code> | Maximum bytes held by the Geo write queue. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.decode-waiters</code> | Maximum requests waiting for a decoder. Defaults to four per decoder. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.input-fragment-bytes</code> | Target input scheduling quantum in bytes (1 MiB for parallel parts in memory mode, 256 KiB otherwise). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-writers</code> | Number of WAL writers (1 or 2). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-buffers</code> | Initial and minimum number of physical WAL buffers across writers (default 4). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-max-buffers</code> | Maximum number of physical WAL buffers across writers. Defaults to four times the initial count, subject to byte limits. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-buffers-bytes</code> | Total WAL buffer byte limit. Without an explicit buffer size, divided across wal-max-buffers if supplied or wal-buffers otherwise. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-buffer-bytes</code> | Fixed size in bytes of each WAL encoding buffer (default 1 MiB unless a total is set). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-inflight-bytes</code> | Maximum bytes between WAL dispatch and query visibility. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-inflight-groups</code> | Maximum WAL groups awaiting sync or publication in frame mode (default 16). Ignored in page mode. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-page-wait</code> | Single-writer WAL page delay from first frame dispatch (0 to 1s). Defaults to 3ms for a single WAL writer unless group-wait is set. A positive value replaces group-wait. Zero keeps frame batching. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-sync-bytes</code> | Target bytes per WAL sync on one writer in frame mode. Ignored in page mode. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-sync-batches</code> | Maximum ready frames per WAL sync on one writer in frame mode. Ignored in page mode. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-segment-bytes</code> | Target WAL segment size in bytes across all writers. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.active-head-bytes</code> | Maximum bytes retained by published active write buffers. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.frozen-head-bytes</code> | Maximum bytes retained by frozen buffers. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-parts-bytes</code> | Maximum bytes retained by all in-memory parts. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.query-cache-bytes</code> | Maximum bytes for the on-demand column cache within the GeoStore budget. Overrides query-cache-percent. See series-pages for automatic settings. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.query-cache-percent</code> | Share of the GeoStore budget for the on-demand column cache, from 1 to 99. See series-pages for automatic settings. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.recovery-bytes</code> | Limit on additional workspace for recovering the database. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.retired-bytes</code> | Maximum retired and potentially retired bytes held by queries. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.metadata-bytes</code> | Byte limit for series definitions, caches and control structures. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.background-bytes</code> | Total workspace limit for Geo background tasks. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.build-work-bytes</code> | Target workspace per in-memory build or merge in bytes. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.install-reserve-bytes</code> | Progress reserve for installing new read sources in bytes. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.active-buffer-bytes</code> | Target bytes for a single shared active buffer. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-part-target-bytes</code> | Target bytes per in-memory part. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-part-max-bytes</code> | Maximum bytes per in-memory part including shared pages. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-parts-target-count</code> | Target number of in-memory parts. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-parts-max-count</code> | Maximum number of installed and pending in-memory parts. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-merge-max-inputs</code> | Maximum inputs per in-memory merge. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-merge-size-ratio</code> | Maximum ratio of largest to smallest merge input. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-parts-flush-bytes</code> | Start selecting parts for disk flush at this many resident bytes. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.flush-batch-bytes</code> | Source payload target in bytes per flush batch. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.flush-batch-rows</code> | Maximum observations in a regular flush batch. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.flush-work-bytes</code> | Workspace limit per disk builder in bytes. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.flush-concurrency</code> | Maximum simultaneous disk builds. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.flush-publish-batches</code> | Maximum ready batches in one durable publication. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.background-concurrency</code> | Maximum concurrent Geo background tasks. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.flush-metadata-bytes</code> | Byte limit for pending disk batches and publication metadata. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.flush-open-files</code> | Maximum open files for Geo background work. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.decode-wait</code> | Maximum time to wait for an available decoder. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.group-wait</code> | Maximum frame batching delay. Zero disables frame waiting. Ignored when wal-page-wait is positive. Use with server mode only. | `1ms` |
| <code class="text-nowrap">--storage.geo.active-max-age</code> | Target maximum residence time in active write buffers. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.flush-interval</code> | Target maximum age from first publication to disk flush scheduling. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.active-head-min-bytes</code> | Guaranteed capacity for active-head in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.active-head-min-percent</code> | Guaranteed capacity for active-head as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.active-head-percent</code> | Maximum capacity for active-head as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.background-min-bytes</code> | Guaranteed capacity for background in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.background-min-percent</code> | Guaranteed capacity for background as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.background-percent</code> | Maximum capacity for background as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.decode-min-bytes</code> | Guaranteed capacity for decode in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.decode-min-percent</code> | Guaranteed capacity for decode as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.decode-percent</code> | Maximum capacity for decode as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.frozen-head-min-bytes</code> | Guaranteed capacity for frozen-head in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.frozen-head-min-percent</code> | Guaranteed capacity for frozen-head as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.frozen-head-percent</code> | Maximum capacity for frozen-head as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-parts-min-bytes</code> | Guaranteed capacity for memory-parts in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-parts-min-percent</code> | Guaranteed capacity for memory-parts as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.memory-parts-percent</code> | Maximum capacity for memory-parts as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.metadata-min-bytes</code> | Guaranteed capacity for metadata in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.metadata-min-percent</code> | Guaranteed capacity for metadata as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.metadata-percent</code> | Maximum capacity for metadata as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.query-cache-min-bytes</code> | Guaranteed capacity for query-cache in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.query-cache-min-percent</code> | Guaranteed capacity for query-cache as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.recovery-min-bytes</code> | Guaranteed capacity for recovery in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.recovery-min-percent</code> | Guaranteed capacity for recovery as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.recovery-percent</code> | Maximum capacity for recovery as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.retired-min-bytes</code> | Guaranteed capacity for retired in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.retired-min-percent</code> | Guaranteed capacity for retired as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.retired-percent</code> | Maximum capacity for retired as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-buffers-min-bytes</code> | Guaranteed capacity for wal-buffers in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-buffers-min-percent</code> | Guaranteed capacity for wal-buffers as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-buffers-percent</code> | Maximum capacity for wal-buffers as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-inflight-min-bytes</code> | Guaranteed capacity for wal-inflight in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-inflight-min-percent</code> | Guaranteed capacity for wal-inflight as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.wal-inflight-percent</code> | Maximum capacity for wal-inflight as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.write-queue-min-bytes</code> | Guaranteed capacity for write-queue in bytes. Overrides the corresponding minimum percentage. Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.write-queue-min-percent</code> | Guaranteed capacity for write-queue as a percentage of the GeoStore budget (0.01 to 100). Use with server mode only. |  |
| <code class="text-nowrap">--storage.geo.write-queue-percent</code> | Maximum capacity for write-queue as a percentage of the GeoStore budget (0.01 to 100). Overridden by the corresponding byte value. Use with server mode only. |  |
| <code class="text-nowrap">--storage.tsdb.retention.time</code> | [DEPRECATED] How long to retain samples in storage. If neither this flag nor "storage.tsdb.retention.size" is set, the retention time defaults to 15d. Units Supported: y, w, d, h, m, s, ms. This flag has been deprecated, use the storage.tsdb.retention.time field in the config file instead. Use with server mode only. |  |
| <code class="text-nowrap">--storage.tsdb.retention.size</code> | [DEPRECATED] Maximum number of bytes that can be stored for blocks. A unit is required, supported units: B, KB, MB, GB, TB, PB, EB. Ex: "512MB". Based on powers-of-2, so 1KB is 1024B. This flag has been deprecated, use the storage.tsdb.retention.size field in the config file instead. Use with server mode only. |  |
| <code class="text-nowrap">--storage.tsdb.no-lockfile</code> | Do not create lockfile in data directory. Use with server mode only. | `false` |
| <code class="text-nowrap">--storage.tsdb.head-chunks-write-queue-size</code> | Size of the queue through which head chunks are written to the disk to be m-mapped, 0 disables the queue completely. Experimental. Use with server mode only. | `0` |
| <code class="text-nowrap">--storage.tsdb.delay-compact-file.path</code> | Path to a JSON file with uploaded TSDB blocks e.g. Thanos shipper meta file. If set TSDB will only compact 1 level blocks that are marked as uploaded in that file, improving external storage integrations e.g. with Thanos sidecar. 1+ level compactions won't be delayed. Use with server mode only. |  |
| <code class="text-nowrap">--storage.agent.path</code> | Base path for metrics storage. Use with agent mode only. | `data-agent/` |
| <code class="text-nowrap">--storage.agent.wal-compression</code> | Compress the agent WAL. If false, the --storage.agent.wal-compression-type flag is ignored. Use with agent mode only. | `true` |
| <code class="text-nowrap">--storage.agent.retention.min-time</code> | Minimum age samples may be before being considered for deletion when the WAL is truncated Use with agent mode only. | `5m` |
| <code class="text-nowrap">--storage.agent.retention.max-time</code> | Maximum age samples may be before being forcibly deleted when the WAL is truncated Use with agent mode only. | `4h` |
| <code class="text-nowrap">--storage.agent.checkpoint-from-in-memory-series</code> | Use only in-memory series data when building a checkpoint. Use with agent mode only. | `false` |
| <code class="text-nowrap">--storage.agent.checkpoint-batch-size</code> | Size of a single WAL log entry chunk to be flushed. Has no effect without --storage.agent.checkpoint-from-in-memory-series flag. Use with agent mode only. | `1000` |
| <code class="text-nowrap">--storage.agent.no-lockfile</code> | Do not create lockfile in data directory. Use with agent mode only. | `false` |
| <code class="text-nowrap">--storage.remote.flush-deadline</code> | How long to wait flushing sample on shutdown or config reload. | `1m` |
| <code class="text-nowrap">--storage.remote.read-sample-limit</code> | Maximum overall number of samples to return via the remote read interface, in a single query. 0 means no limit. This limit is ignored for streamed response types. Use with server mode only. | `5e7` |
| <code class="text-nowrap">--storage.remote.read-concurrent-limit</code> | Maximum number of concurrent remote read calls. 0 means no limit. Use with server mode only. | `10` |
| <code class="text-nowrap">--storage.remote.read-max-bytes-in-frame</code> | Maximum number of bytes in a single frame for streaming remote read response types before marshalling. Note that client might have limit on frame size as well. 1MB as recommended by protobuf by default. Use with server mode only. | `1048576` |
| <code class="text-nowrap">--web.search.max-limit</code> | Hard upper bound on the "limit" query parameter accepted by the experimental search API (--enable-feature=search-api). Requests with a higher limit are rejected with HTTP 400. 0 disables the cap. Use with server mode only. | `10000` |
| <code class="text-nowrap">--rules.alert.for-outage-tolerance</code> | Max time to tolerate prometheus outage for restoring "for" state of alert. Use with server mode only. | `1h` |
| <code class="text-nowrap">--rules.alert.for-grace-period</code> | Minimum duration between alert and restored "for" state. This is maintained only for alerts with configured "for" time greater than grace period. Use with server mode only. | `10m` |
| <code class="text-nowrap">--rules.alert.resend-delay</code> | Minimum amount of time to wait before resending an alert to Alertmanager. Use with server mode only. | `1m` |
| <code class="text-nowrap">--rules.max-concurrent-evals</code> | Global concurrency limit for independent rules that can run concurrently. When set, "query.max-concurrency" may need to be adjusted accordingly. Use with server mode only. | `4` |
| <code class="text-nowrap">--alertmanager.notification-queue-capacity</code> | The capacity of the queue for pending Alertmanager notifications. Use with server mode only. | `10000` |
| <code class="text-nowrap">--alertmanager.notification-batch-size</code> | The maximum number of notifications per batch to send to the Alertmanager. Use with server mode only. | `256` |
| <code class="text-nowrap">--alertmanager.drain-notification-queue-on-shutdown</code> | Send any outstanding Alertmanager notifications when shutting down. If false, any outstanding Alertmanager notifications will be dropped when shutting down. Use with server mode only. | `true` |
| <code class="text-nowrap">--query.lookback-delta</code> | The maximum lookback duration for retrieving metrics during expression evaluations and federation. Use with server mode only. | `5m` |
| <code class="text-nowrap">--query.timeout</code> | Maximum time a query may take before being aborted. Use with server mode only. | `2m` |
| <code class="text-nowrap">--query.max-concurrency</code> | Maximum number of queries executed concurrently. Use with server mode only. | `20` |
| <code class="text-nowrap">--query.max-samples</code> | Maximum number of samples a single query can load into memory. Note that queries will fail if they try to load more samples than this into memory, so this also limits the number of samples a query can return. Use with server mode only. | `50000000` |
| <code class="text-nowrap">--enable-feature</code> <code class="text-nowrap">...</code> | Comma separated feature names to enable. Valid options: concurrent-rule-eval, created-timestamp-zero-ingestion, delayed-compaction, exemplar-storage, extra-scrape-metrics, histograms-st-encoding, memory-snapshot-on-shutdown, metadata-wal-records, old-ui, openmetrics2, otlp-deltatocumulative, otlp-native-delta-ingestion, promql-binop-fill-modifiers, promql-delayed-name-removal, promql-experimental-functions, promql-per-step-stats, promql-unquoted-utf8-names, query-cost, search-api, st-storage, st-synthesis, type-and-unit-labels, use-start-timestamps, use-uncached-io, xor2-encoding, zstd-scrape. See https://prometheus.io/docs/prometheus/latest/feature_flags/ for more details. |  |
| <code class="text-nowrap">--agent</code> | Run Prometheus in 'Agent mode'. |  |
| <code class="text-nowrap">--log.level</code> | Only log messages with the given severity or above. One of: [debug, info, warn, error] Deprecated: set runtime.log_level in the configuration file instead. | `info` |
| <code class="text-nowrap">--log.format</code> | Output format of log messages. One of: [logfmt, json] | `logfmt` |


