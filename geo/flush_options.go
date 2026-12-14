// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

type flushLimits struct {
	WorkBytes, Concurrency, PublishBatches, MetadataBytes, MinimumBytes int
}

func flushSettings(o StoreOptions) flushLimits {
	return flushLimits{
		WorkBytes: o.FlushWorkBytes, Concurrency: o.FlushConcurrency,
		PublishBatches: o.FlushPublishBatches, MetadataBytes: o.FlushMetadataBytes,
		MinimumBytes: o.minWork(),
	}
}
