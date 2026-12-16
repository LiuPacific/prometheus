// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import "io"

const resultPageBytes = 16 << 10

type resultPage struct {
	next *resultPage
	data []byte
}

// EncodedResult holds a complete JSON or protobuf response. No part, mmap or
// observation pin survives encoding. Pages must be released after writing.
type EncodedResult struct {
	q          *Query
	first      resultPage
	tail       *resultPage
	size, held int
}

// Len is the wire size, excluding any transport framing.
func (r *EncodedResult) Len() int { return r.size }

// WriteTo writes the validated response pages in order.
func (r *EncodedResult) WriteTo(w io.Writer) (int64, error) {
	var total int64
	for p := &r.first; p != nil; p = p.next {
		if len(p.data) == 0 {
			continue
		}
		n, err := w.Write(p.data)
		total += int64(n)
		if err != nil {
			return total, err
		}
		if n != len(p.data) {
			return total, io.ErrShortWrite
		}
	}
	return total, nil
}

// Release returns all live output reservations, including on a failed write.
func (r *EncodedResult) Release() {
	if r.q != nil {
		r.q.ReleaseBytes(r.held)
		*r = EncodedResult{}
	}
}

// addPage obtains capacity before the allocation. Every response owns
// its blocks until Release, even if the client disconnects.
func (r *EncodedResult) addPage(n int) error {
	if err := r.q.ReserveBytes(n + 64); err != nil {
		return err
	}
	r.held += n + 64
	if r.tail == nil {
		r.tail = &r.first
	} else {
		r.tail.next = &resultPage{}
		r.tail = r.tail.next
	}
	r.tail.data = make([]byte, 0, n)
	return nil
}
