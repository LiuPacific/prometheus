// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/common/model"

	"github.com/prometheus/prometheus/geo/writepb"
	v2 "github.com/prometheus/prometheus/geo/writepb/v2"
)

const (

	// AcknowledgedHeader counts all confirmed input observations, including retries.
	AcknowledgedHeader = writepb.AcknowledgedHeader
)

// MetricSchema defines the geometry and typed fields accepted for a metric.
type MetricSchema struct {
	// IdentityLabels declares the dimensions needed for an expected-key query.
	IdentityLabels        []string          `yaml:"identity_labels,omitempty"`
	MaxAge                *model.Duration   `yaml:"max_age,omitempty"`
	Geometry              string            `yaml:"geometry"`
	DefaultCRS            string            `yaml:"default_crs,omitempty"`
	ObservationAttributes map[string]string `yaml:"observation_attributes,omitempty"`
	PointAttributes       map[string]string `yaml:"point_attributes,omitempty"`
}

// ReceiverOptions limits the receiver's wire buffers and decoded message sizes.
type ReceiverOptions struct {
	layouts             map[string]*nativeLayout
	labelCache          *labelCache
	MaxCompressedBytes  int                     `yaml:"max_compressed_bytes,omitempty"`
	MaxDecodedBytes     int                     `yaml:"max_decoded_bytes,omitempty"`
	MaxObservationBytes int                     `yaml:"max_observation_bytes,omitempty"`
	MaxObservations     int                     `yaml:"max_observations,omitempty"`
	MaxMembers          int                     `yaml:"max_members,omitempty"`
	DecodeConcurrency   int                     `yaml:"decode_concurrency,omitempty"`
	Metrics             map[string]MetricSchema `yaml:"metrics,omitempty"`
}

// DefaultReceiverOptions supplies bounded starting limits for Geo Remote Write.
func DefaultReceiverOptions() ReceiverOptions {
	return ReceiverOptions{
		MaxCompressedBytes: 4 << 20, MaxDecodedBytes: 16 << 20, MaxObservationBytes: 8 << 20,
		MaxObservations: 10000, MaxMembers: 100000, DecodeConcurrency: 4,
	}
}

// Validate checks the receiver limits and the field declarations shared by a metric's series.
func (o ReceiverOptions) Validate() error {
	if o.MaxCompressedBytes <= 0 || o.MaxDecodedBytes <= 0 || o.MaxObservationBytes <= 0 ||
		o.MaxObservations <= 0 || o.MaxMembers <= 0 || o.DecodeConcurrency <= 0 || o.DecodeConcurrency > math.MaxInt/4 {
		return errors.New("geo receiver limits must be positive")
	}
	for metric, schema := range o.Metrics {
		if !model.UTF8Validation.IsValidMetricName(metric) {
			return errors.New("invalid Geo metric name")
		}
		if schema.MaxAge != nil && *schema.MaxAge < 0 {
			return fmt.Errorf("metric %q requires a nonnegative max_age", metric)
		}
		if schema.Geometry != "point" && schema.Geometry != "multipoint" {
			return fmt.Errorf("metric %q requires geometry point or multipoint", metric)
		}
		seen := map[string]struct{}{}
		for _, name := range schema.IdentityLabels {
			if !model.UTF8Validation.IsValidLabelName(name) || name == model.MetricNameLabel {
				return fmt.Errorf("metric %q has invalid identity label %q", metric, name)
			}
			if _, ok := seen[name]; ok {
				return fmt.Errorf("metric %q has duplicate identity label %q", metric, name)
			}
			seen[name] = struct{}{}
		}
		for _, fields := range []map[string]string{schema.ObservationAttributes, schema.PointAttributes} {
			for name, kind := range fields {
				if name == "" || (kind != "float64" && kind != "string") {
					return fmt.Errorf("invalid attribute declaration %q for metric %q", name, metric)
				}
			}
		}
		if typ, ok := schema.ObservationAttributes["crs"]; ok && typ != "string" {
			return fmt.Errorf("metric %q requires string observation attribute crs", metric)
		}
	}
	return nil
}

// Receiver accepts Snappy block-compressed Geo Remote Write requests.
type Receiver struct {
	metrics *storeMetrics
	store   interface {
		writePrepared(context.Context, []Record, *decodeLease) error
	}
	limits                StoreOptions
	budget                *ledger
	labels                *labelCache
	mu                    sync.Mutex
	opts                  *ReceiverOptions
	inflight              int
	waiters, waitingBytes int
	pending               list.List
}

// NewReceiver constructs a receiver backed by the local store.
func NewReceiver(store *Store, opts ReceiverOptions) (*Receiver, error) {
	r := &Receiver{store: store, metrics: store.metrics, limits: store.opts, budget: store.budget, labels: store.labels}
	if err := r.ApplyOptions(opts); err != nil {
		return nil, err
	}
	return r, nil
}

// ApplyOptions installs an immutable schema snapshot. In-flight requests retain their
// original schema and continue to count against the new limits until they finish.
func (r *Receiver) ApplyOptions(opts ReceiverOptions) error {
	if err := opts.Validate(); err != nil {
		return err
	}
	opts.labelCache = r.labels
	opts.layouts = make(map[string]*nativeLayout, len(opts.Metrics))
	opts.Metrics = maps.Clone(opts.Metrics)
	for name, schema := range opts.Metrics {
		if schema.MaxAge != nil {
			age := *schema.MaxAge
			schema.MaxAge = &age
		}
		schema.IdentityLabels = slices.Clone(schema.IdentityLabels)
		schema.PointAttributes = maps.Clone(schema.PointAttributes)
		schema.ObservationAttributes = maps.Clone(schema.ObservationAttributes)
		layout := &nativeLayout{observation: internFields(schema.ObservationAttributes), point: internFields(schema.PointAttributes)}
		layout.observation["crs"] = "crs"
		opts.layouts[name] = layout
		opts.Metrics[name] = schema
	}
	r.mu.Lock()
	r.opts = &opts
	r.wakeAdmissions()
	r.mu.Unlock()
	return nil
}

// QuerySchemas returns the immutable schema snapshot used by a new query.
func (r *Receiver) QuerySchemas() map[string]MetricSchema {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.opts.Metrics
}

// A completed decoder releases its execution slot before waiting for queue
// space. Its remaining allocation stays in D until individual pages move.
type decodeLease struct {
	input                     *decodeArray[Record]
	b                         *ledger
	bytes, retained, promised int
	receipt                   bool
}

// Caller holds b.mu. The estimate includes the Snappy destination,
// protobuf transient storage and native column builders. Cap speculation
// independently of request size, and never require permanently occupied J,
// WAL buffers, pinned pages, or the protected flush channel to become available.
func (b *ledger) decodeFootprint(compressed int) int {
	ceiling := max(0, b.longRoom(metadataStage)-b.receiptCost()) + b.floor[decodeStage]
	hint := min(64<<10+8*compressed, b.accounts[decodeStage].limit/4, b.limit/16, ceiling)
	return max(compressed, hint)
}

func (l *decodeLease) trim(keep int) {
	if l.promised == 0 && l.bytes == keep {
		return
	}
	b := l.b
	b.mu.Lock()
	b.promise(decodeStage, -l.promised)
	b.private(decodeStage, keep-l.bytes)
	b.commit(decodeStage)
	b.mu.Unlock()
	l.bytes, l.promised = keep, 0
}

func (l *decodeLease) release() {
	l.trim(0)
	if l.receipt {
		l.b.releaseReceipt()
		l.receipt = false
	}
}

func (l *decodeLease) grow(n int) error {
	b := l.b
	if n > b.accounts[decodeStage].limit-l.bytes {
		return ErrTooLarge
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	take := min(l.promised, n)
	if more := n - take; more > 0 {
		if more > b.room(decodeStage) || b.accounts[decodeStage].used()+more > b.goal(decodeStage) {
			b.reclaimRecent(more)
			b.dropScratch()
		}
		if more > b.room(decodeStage) {
			b.samples[decodeStage].global++
			return ErrBusy
		}
		if !b.permit(decodeStage, more, b.accounts[decodeStage].used() == l.bytes+l.promised) {
			return ErrBusy
		}
	}
	b.promise(decodeStage, -take)
	b.private(decodeStage, n)
	b.commit(decodeStage)
	l.promised -= take
	l.bytes += n
	return nil
}

// Only the head of this bounded FIFO competes for admission. Waking all
// blocked clients on every slot release causes lock contention and lets
// newly arrived decoders repeatedly overtake older requests.
func (r *Receiver) wakeAdmissions() {
	if head := r.pending.Front(); head != nil {
		select {
		case head.Value.(chan struct{}) <- struct{}{}:
		default:
		}
	}
}

func (r *Receiver) noteDecodePressure(cause string) {
	if r.metrics != nil {
		r.metrics.decodeBlocked.WithLabelValues(cause).Inc()
	}
}

func (r *Receiver) decodeError(w http.ResponseWriter, err error, stage string) {
	if errors.Is(err, ErrBusy) {
		r.noteDecodePressure(stage)
	}
	r.writeError(w, err, "decode_busy")
}

func (r *Receiver) acquire(ctx context.Context, length int64) (*ReceiverOptions, decodeLease, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var timer *time.Timer
	var entry *list.Element
	for {
		if err := ctx.Err(); err != nil {
			return nil, decodeLease{}, err
		}
		opts := r.opts
		if length > int64(opts.MaxCompressedBytes) {
			return nil, decodeLease{}, ErrTooLarge
		}
		reserved := opts.MaxCompressedBytes
		if length >= 0 {
			reserved = int(length)
		}
		if reserved > r.limits.DecodeBytes {
			return nil, decodeLease{}, ErrTooLarge
		}
		var space <-chan struct{}
		var pressure bool
		var waiting stage
		if r.pending.Front() == entry && r.inflight < opts.DecodeConcurrency {
			// Reserve the receipt and decoder atomically. Subscribe to
			// frees under the same lock, including transfers after the
			// decoder has already yielded its execution slot.
			b := r.budget
			b.mu.Lock()
			// Budget a typical expansion before reading a compressed body.
			// The hint is not a minimum admission size. A single request may
			// still use all of D, and larger expansions take exact top-ups.
			needed, receipt := b.decodeFootprint(reserved), b.receiptCost()
			cost := func() int { return max(0, needed-b.gap(decodeStage)) + max(0, receipt-b.gap(metadataStage)) }
			if needed > b.goal(decodeStage)-b.accounts[decodeStage].used() || cost() > b.free() {
				b.reclaimRecent(cost())
				b.dropScratch()
			}
			// At the minimum budget only the compressed body is mandatory.
			if cost() > max(0, b.free()) && b.accounts[decodeStage].used() == 0 {
				needed = reserved
			}
			pressure = cost() > max(0, b.free())
			switch {
			case pressure:
				b.samples[decodeStage].global++
			case receipt != 0 && !b.permit(metadataStage, receipt, false):
				if receipt <= b.accounts[metadataStage].left() {
					waiting = metadataStage
				}
			case !b.permit(decodeStage, needed, b.accounts[decodeStage].used() == 0):
				if needed <= b.accounts[decodeStage].left() {
					waiting = decodeStage
				}
			default:
				b.private(decodeStage, reserved)
				b.promise(decodeStage, needed-reserved)
				b.claimReceipt()
				b.commit(decodeStage, metadataStage)
				b.mu.Unlock()
				r.inflight++
				return opts, decodeLease{b: b, bytes: reserved, promised: needed - reserved, receipt: true}, nil
			}
			if waiting != noStage {
				b.beginWait(waiting, time.Now())
			}
			space = b.spaceAvailable()
			b.mu.Unlock()
		}
		if timer == nil {
			// Pending clients hold sockets and unconsumed request bodies. Bound
			// both their number and total advertised bytes during a short burst.
			waiters := r.limits.DecodeWaiters
			if waiters == 0 {
				waiters = 4 * opts.DecodeConcurrency
			}
			if r.waiters >= waiters || reserved > r.limits.DecodeBytes-r.waitingBytes {
				r.budget.endWait(waiting)
				r.noteDecodePressure("waiting_limit")
				return nil, decodeLease{}, ErrBusy
			}
			if r.metrics != nil {
				defer r.metrics.trackDecoder(reserved)()
			}
			r.waiters++
			r.waitingBytes += reserved
			timer = time.NewTimer(r.limits.DecodeWait)
			entry = r.pending.PushBack(make(chan struct{}, 1))
			defer func() {
				timer.Stop()
				r.waiters--
				r.waitingBytes -= reserved
				head := r.pending.Front() == entry
				r.pending.Remove(entry)
				if head && r.inflight < r.opts.DecodeConcurrency {
					r.wakeAdmissions()
				}
			}()
		}
		wake := entry.Value.(chan struct{})
		r.mu.Unlock()
		if pressure {
			r.budget.waitForCapacity(1)
		}
		var err error
		select {
		case <-wake:
		case <-space:
		case <-ctx.Done():
			err = ctx.Err()
		case <-timer.C:
			r.noteDecodePressure("deadline")
			err = ErrBusy
		}
		r.budget.endWait(waiting)
		if pressure {
			r.budget.waitForCapacity(-1)
		}
		r.mu.Lock()
		if err != nil {
			return nil, decodeLease{}, err
		}
	}
}

// ServeHTTP verifies the complete request before handing observations to the store.
func (r *Receiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		r.reject(w, "method", "expected POST", http.StatusMethodNotAllowed)
		return
	}
	mediaType, params, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	columnar := params["proto"] == v2.MessageName
	if err != nil || mediaType != "application/x-protobuf" || !columnar ||
		!strings.EqualFold(strings.TrimSpace(req.Header.Get("Content-Encoding")), "snappy") {
		r.reject(w, "media_type", "expected Snappy block-compressed "+v2.MessageName, http.StatusUnsupportedMediaType)
		return
	}
	opts, lease, err := r.acquire(req.Context(), req.ContentLength)
	if err != nil {
		r.writeError(w, err, "decode_busy")
		return
	}
	reserved := lease.bytes
	defer lease.release()
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		r.mu.Lock()
		r.inflight--
		r.wakeAdmissions()
		r.mu.Unlock()
	}
	defer release()

	// For a known Content-Length, bound the read by the reservation as well.
	body := lease.buffer(reserved)
	source := http.MaxBytesReader(w, req.Body, int64(reserved))
	read, err := io.ReadFull(source, body)
	if req.ContentLength < 0 && (errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)) {
		body = body[:read]
		err = nil
	} else if err == nil {
		var end [1]byte
		_, err = source.Read(end[:])
		if errors.Is(err, io.EOF) {
			err = nil
		}
	}
	if err != nil {
		var tooLarge *http.MaxBytesError
		switch {
		case req.Context().Err() != nil:
			r.reject(w, "canceled", "Geo write canceled", http.StatusServiceUnavailable)
		case errors.As(err, &tooLarge):
			r.writeError(w, ErrTooLarge, "decode_busy")
		default:
			r.reject(w, "bad_data", "could not read request body", http.StatusBadRequest)
		}
		return
	}
	if bytes.HasPrefix(body, []byte("\xff\x06\x00\x00sNaPpY")) {
		r.reject(w, "media_type", "Snappy framed streams are unsupported", http.StatusUnsupportedMediaType)
		return
	}
	n, err := snappy.DecodedLen(body)
	if err != nil {
		r.reject(w, "bad_data", "invalid Snappy block", http.StatusBadRequest)
		return
	}
	if n > opts.MaxDecodedBytes {
		r.writeError(w, ErrTooLarge, "decode_busy")
		return
	}
	if err = lease.grow(n); err != nil {
		r.decodeError(w, err, "snappy")
		return
	}
	decoded, err := snappy.Decode(lease.buffer(n), body)
	lease.recycle(body)
	body = nil
	if err != nil {
		r.reject(w, "bad_data", "invalid Snappy block", http.StatusBadRequest)
		return
	}
	credit := 0
	charge := func(n int) error {
		if err := req.Context().Err(); err != nil {
			return err
		}
		if n <= credit {
			credit -= n
			return nil
		}
		need := n - credit
		add := max(need, 32<<10)
		if err := lease.grow(add); err != nil {
			if add == need {
				return err
			}
			add = need
			if err := lease.grow(add); err != nil {
				return err
			}
		}
		credit += add - n
		return nil
	}
	records, err := decodeV2Records(decoded, opts, &lease, charge)
	lease.recycle(decoded)
	if err != nil {
		if errors.Is(err, ErrBusy) || errors.Is(err, ErrTooLarge) || errors.Is(err, ErrConflict) || req.Context().Err() != nil {
			r.decodeError(w, err, "columns")
		} else {
			r.reject(w, "bad_data", err.Error(), http.StatusBadRequest)
		}
		return
	}
	if err = packPointRows(records, r.limits, charge); err != nil {
		r.decodeError(w, err, "packing")
		return
	}
	lease.trim(lease.bytes - credit)
	// No further parsing occurs. Release execution capacity while the request
	// and all retained allocations remain covered through handoff.
	release()
	err = r.store.writePrepared(req.Context(), records, &lease)
	if err != nil {
		r.writeError(w, err, "store_busy")
		return
	}
	w.Header().Set(AcknowledgedHeader, strconv.Itoa(len(records)))
	w.WriteHeader(http.StatusNoContent)
}

func (r *Receiver) reject(w http.ResponseWriter, reason, msg string, code int) {
	if r.metrics != nil {
		r.metrics.rejected.WithLabelValues(reason).Inc()
	}
	http.Error(w, msg, code)
}

func (r *Receiver) writeError(w http.ResponseWriter, err error, busyReason string) {
	switch {
	case errors.Is(err, ErrSeriesLimit):
		r.reject(w, "series_limit", "Geo series metadata limit reached", http.StatusTooManyRequests)
	case errors.Is(err, ErrBusy):
		w.Header().Set("Retry-After", "1")
		r.reject(w, busyReason, "Geo write capacity is temporarily exhausted", http.StatusTooManyRequests)
	case errors.Is(err, ErrTooLarge):
		r.reject(w, "too_large", "Geo payload exceeds configured limits", http.StatusRequestEntityTooLarge)
	case errors.Is(err, ErrConflict):
		r.reject(w, "conflict", err.Error(), http.StatusBadRequest)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		r.reject(w, "canceled", "GeoStore write failed", http.StatusInternalServerError)
	default:
		r.reject(w, "storage", "GeoStore write failed", http.StatusInternalServerError)
	}
}
