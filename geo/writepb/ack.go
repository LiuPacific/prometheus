// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package writepb

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// AcknowledgedHeader identifies a successful Geo write and counts all input
// observations, including empty scans and idempotent retries.
const AcknowledgedHeader = "X-GeoPrometheus-Observations-Acknowledged"

// CheckAcknowledgement verifies delivery of the specified number of input
// observations. The caller remains responsible for closing the response body.
func CheckAcknowledgement(resp *http.Response, expected int) error {
	if expected < 1 {
		return errors.New("geo write requires at least one observation")
	}
	if resp == nil {
		return errors.New("missing Geo write response")
	}
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("geo write returned HTTP %d, expected 204", resp.StatusCode)
	}
	values := resp.Header.Values(AcknowledgedHeader)
	if len(values) != 1 {
		return fmt.Errorf("expected one %s header", AcknowledgedHeader)
	}
	n, err := strconv.ParseUint(strings.TrimSpace(values[0]), 10, 64)
	if err != nil {
		return fmt.Errorf("invalid %s: %w", AcknowledgedHeader, err)
	}
	if n != uint64(expected) {
		return fmt.Errorf("geo write acknowledged %d observations, expected %d", n, expected)
	}
	return nil
}
