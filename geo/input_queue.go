// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

// itemQueue links descriptors in their original, quota-charged input
// pages. No pointer vector has to grow with the number of waiting rows.
// Only the admission queue needs Store.mu. All other queues, including
// retries, are owned by the commit loop. Unlink before transferring a row.
type itemQueue struct {
	first, last *item
	count       int
}

func (q *itemQueue) push(i *item) {
	if q.last != nil {
		q.last.next = i
	} else {
		q.first = i
	}
	q.last = i
	q.count++
}

func (q *itemQueue) unlink(prev, i *item) {
	if prev == nil {
		q.first = i.next
	} else {
		prev.next = i.next
	}
	if q.last == i {
		q.last = prev
	}
	i.next = nil
	q.count--
}

// join consumes the given queue. No row may be enqueued twice.
func (q *itemQueue) join(src itemQueue) {
	if src.first == nil {
		return
	}
	if q.last == nil {
		*q = src
		return
	}
	q.last.next = src.first
	q.last = src.last
	q.count += src.count
}
