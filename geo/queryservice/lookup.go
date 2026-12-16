// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package queryservice

import (
	"context"

	"github.com/prometheus/prometheus/geo"
	readv1 "github.com/prometheus/prometheus/geo/readpb/v1"
)

// Lookup opens a fresh snapshot per request, including within a session.
// Close the result with Release after the last response byte, before
// passing the same buffer to another lookup.
func (s *Service) Lookup(ctx context.Context, request *readv1.LookupRequest, limits Limits, buf *geo.LookupBuffer) (*geo.EncodedResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.open().Lookup(ctx, request, limits.MaxSamples/2, buf)
}
