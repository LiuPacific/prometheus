// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"encoding/binary"
	"errors"
	"math/bits"
)

// Each page can be decoded independently; scans share a segment but keep an
// exact observation boundary. Encoding uses at most one member page of scratch.
const scanPageMembers = 256

var errNativePart = errors.New("invalid native Geo part")

type partCursor []byte

func (b *partCursor) num() (uint64, error) {
	n, k := binary.Uvarint(*b)
	if k <= 0 {
		return 0, errNativePart
	}
	*b = (*b)[k:]
	return n, nil
}

func unsignedSize(n uint64) int { return max(1, (bits.Len64(n)+6)/7) }
