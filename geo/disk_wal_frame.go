// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bufio"
	"encoding/binary"
	"hash/crc32"
	"math/bits"
)

// walRecordSize accounts for the actual compact frame, including both length fields.
func walRecordSize(r Record, definition bool) int {
	labels := 0
	if definition {
		labels = len(r.Series)
	}
	return frameHeader + 16 + max(1, (bits.Len(uint(labels))+6)/7) + labels +
		max(1, (bits.Len(uint(len(r.CRS)))+6)/7) + len(r.CRS) + r.wireBodySize()
}

// Encode small observations directly in the group buffer. A large scan can
// use its queued body throughout checksum calculation and writing.
func writeWALFrame(w *bufio.Writer, lsn uint64, r Record, version string, scratchLimit int) (int, error) {
	if version == "GWL3" && r.SeriesID != lsn {
		r.Series = ""
	}
	upper := walRecordSize(r, true)
	if upper <= w.Size() {
		if upper > w.Available() {
			if err := w.Flush(); err != nil {
				return 0, err
			}
		}
		frame := w.AvailableBuffer()[:frameHeader]
		frame = appendPackedRecord(frame, r)
		if r.native != nil && r.Body == nil {
			frame = r.appendNativeBody(frame)
		}
		payload := frame[frameHeader:]
		putFrameHeader(frame[:frameHeader], version, lsn, len(payload), crc32.Checksum(payload, checksums))
		return w.Write(frame)
	}
	if r.native != nil && r.Body == nil {
		if upper > scratchLimit {
			return writeLargeNativeWALFrame(w, lsn, r, version, upper)
		}
		body, err := recordBody(r)
		if err != nil {
			return 0, err
		}
		r.Body = body
		r.native = nil
	}
	var meta [16 + binary.MaxVarintLen64]byte
	little.PutUint64(meta[:], r.SeriesID)
	little.PutUint64(meta[8:], uint64(r.Time))
	k := binary.PutUvarint(meta[16:], uint64(len(r.Series)))
	prefix := meta[:16+k]
	var length [binary.MaxVarintLen64]byte
	lengthBytes := length[:binary.PutUvarint(length[:], uint64(len(r.CRS)))]
	size := len(prefix) + len(r.Series) + len(lengthBytes) + len(r.CRS) + len(r.Body)
	sum := crc32.Checksum(prefix, checksums)
	sum = checksumString(sum, r.Series)
	sum = crc32.Update(sum, checksums, lengthBytes)
	sum = checksumString(sum, r.CRS)
	sum = crc32.Update(sum, checksums, r.Body)
	var header [frameHeader]byte
	putFrameHeader(header[:], version, lsn, size, sum)
	if _, err := w.Write(header[:]); err != nil {
		return 0, err
	}
	if _, err := w.Write(prefix); err != nil {
		return 0, err
	}
	if _, err := w.WriteString(r.Series); err != nil {
		return 0, err
	}
	if _, err := w.Write(lengthBytes); err != nil {
		return 0, err
	}
	if _, err := w.WriteString(r.CRS); err != nil {
		return 0, err
	}
	if _, err := w.Write(r.Body); err != nil {
		return 0, err
	}
	return frameHeader + size, nil
}

func checksumString(sum uint32, s string) uint32 {
	for s != "" {
		n := min(len(s), 512)
		sum = crc32.Update(sum, checksums, []byte(s[:n]))
		s = s[n:]
	}
	return sum
}

func putFrameHeader(h []byte, version string, n uint64, size int, sum uint32) {
	copy(h, version)
	little.PutUint64(h[4:], n)
	little.PutUint64(h[12:], uint64(size))
	little.PutUint32(h[20:], sum)
	little.PutUint32(h[24:], crc32.Checksum(h[:24], checksums))
}
