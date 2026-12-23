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
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/common/model"
	"go.uber.org/atomic"

	"github.com/prometheus/prometheus/geo/catalog"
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
	Indexes               *MetricIndexes    `yaml:"indexes,omitempty"`
	MaxAge                *model.Duration   `yaml:"max_age,omitempty"`
	Geometry              string            `yaml:"geometry"`
	DefaultCRS            string            `yaml:"default_crs,omitempty"`
	ObservationAttributes map[string]string `yaml:"observation_attributes,omitempty"`
	PointAttributes       map[string]string `yaml:"point_attributes,omitempty"`
}

// ReceiverOptions limits the receiver's wire buffers and decoded message sizes.
type ReceiverOptions struct {
	catalog             *catalog.Snapshot
	layouts             map[string]*nativeLayout
	singletons          map[string]map[string]MetricSchema
	labelCache          *labelCache
	MaxCompressedBytes  int                     `yaml:"max_compressed_bytes,omitempty"`
	MaxDecodedBytes     int                     `yaml:"max_decoded_bytes,omitempty"`
	MaxObservationBytes int                     `yaml:"max_observation_bytes,omitempty"`
	MaxObservations     int                     `yaml:"max_observations,omitempty"`
	MaxAreaChecks       int                     `yaml:"max_area_checks,omitempty"`
	MaxMembers          int                     `yaml:"max_members,omitempty"`
	DecodeConcurrency   int                     `yaml:"decode_concurrency,omitempty"`
	Metrics             map[string]MetricSchema `yaml:"metrics,omitempty"`
}

// DefaultReceiverOptions supplies bounded starting limits for Geo Remote Write.
// It samples the current GOMAXPROCS each time a configuration is loaded.
func DefaultReceiverOptions() ReceiverOptions {
	return ReceiverOptions{
		MaxCompressedBytes: 4 << 20, MaxDecodedBytes: 16 << 20, MaxObservationBytes: 8 << 20,
		MaxObservations: 10000, MaxMembers: 100000, MaxAreaChecks: 16000000,
		DecodeConcurrency: runtime.GOMAXPROCS(0),
	}
}

// Validate checks the receiver limits and the field declarations shared by a metric's series.
func (o ReceiverOptions) Validate() error {
	if o.MaxCompressedBytes <= 0 || o.MaxDecodedBytes <= 0 || o.MaxObservationBytes <= 0 ||
		o.MaxObservations <= 0 || o.MaxMembers <= 0 || o.MaxAreaChecks <= 0 || o.DecodeConcurrency <= 0 || o.DecodeConcurrency > math.MaxInt/4 {
		return errors.New("geo receiver limits must be positive")
	}
	for metric, schema := range o.Metrics {
		if !model.UTF8Validation.IsValidMetricName(metric) {
			return errors.New("invalid Geo metric name")
		}
		if schema.MaxAge != nil && *schema.MaxAge < 0 {
			return fmt.Errorf("metric %q requires a nonnegative max_age", metric)
		}
		if schema.Indexes != nil {
			if _, err := schema.Indexes.Spatial.duration(); err != nil {
				return fmt.Errorf("metric %q: indexes.spatial.%w", metric, err)
			}
		}
		kind := schemaKind(schema.Geometry)
		if kind == 0 {
			return fmt.Errorf("metric %q has unknown geometry %q", metric, schema.Geometry)
		}
		if kind > scanBody && len(schema.PointAttributes) != 0 {
			return fmt.Errorf("metric %q: %s does not accept point_attributes", metric, schema.Geometry)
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
	queryOptions          atomic.Pointer[ReceiverOptions]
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
	p, err := r.PrepareOptions(opts)
	if err != nil {
		return err
	}
	// Standalone callers can race with Store.Close.
	s := r.lockOptions()
	if s != nil && s.closed {
		s.filesMu.RUnlock()
		r.mu.Unlock()
		return errClosed
	}
	p.publishLocked(s)
	return nil
}

// PreparedOptions binds one immutable configuration to its original receiver.
type PreparedOptions struct {
	receiver *Receiver
	opts     *ReceiverOptions
}

// PrepareOptions validates and copies the declarations without changing the
// active receiver or its indexes. Discarding the result needs no cleanup.
func (r *Receiver) PrepareOptions(opts ReceiverOptions) (*PreparedOptions, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	opts.labelCache = r.labels
	opts.layouts = make(map[string]*nativeLayout, len(opts.Metrics))
	opts.Metrics = maps.Clone(opts.Metrics)
	// Build exact-name selections once per immutable schema generation.
	// Multiple in-flight queries can retain them across a receiver reload.
	opts.singletons = nil
	if len(opts.Metrics) > 1 {
		opts.singletons = make(map[string]map[string]MetricSchema, len(opts.Metrics))
	}
	for name, schema := range opts.Metrics {
		if schema.MaxAge != nil {
			age := *schema.MaxAge
			schema.MaxAge = &age
		}
		if schema.Indexes != nil {
			indexes := *schema.Indexes
			schema.Indexes = &indexes
		}
		schema.IdentityLabels = slices.Clone(schema.IdentityLabels)
		schema.PointAttributes = maps.Clone(schema.PointAttributes)
		schema.ObservationAttributes = maps.Clone(schema.ObservationAttributes)
		layout := &nativeLayout{observation: internFields(schema.ObservationAttributes), point: internFields(schema.PointAttributes)}
		layout.observation["crs"] = "crs"
		opts.layouts[name] = layout
		opts.Metrics[name] = schema
		if opts.singletons != nil {
			opts.singletons[name] = map[string]MetricSchema{name: schema}
		}
	}
	return &PreparedOptions{receiver: r, opts: &opts}, nil
}

// Publish installs the prepared configuration. The caller must keep the store
// open through publication. Use ApplyOptions if Close can run concurrently.
func (p *PreparedOptions) Publish() {
	s := p.receiver.lockOptions()
	p.publishLocked(s)
}

// Lock the receiver before acquiring the store's file lease.
func (r *Receiver) lockOptions() *Store {
	r.mu.Lock()
	s, _ := r.store.(*Store)
	if s != nil {
		s.filesMu.RLock()
	}
	return s
}

// Install the prepared configuration and release the locks taken by lockOptions.
func (p *PreparedOptions) publishLocked(s *Store) {
	r := p.receiver
	if s != nil {
		s.configureSpatial(p.opts.Metrics)
		s.filesMu.RUnlock()
	}
	r.opts = p.opts
	// A reader only needs the immutable schema generation. Do not wait
	// for a burst of decoder admissions or a budget reclamation here.
	r.queryOptions.Store(p.opts)
	r.wakeAdmissions()
	r.mu.Unlock()
}

// NewQuery captures metric declarations and a static catalog in one atomic load.
func (r *Receiver) NewQuery(v View, limits QueryLimits) *Query {
	return r.queryOptions.Load().newQuery(v, limits)
}

// NewQuery uses this configuration even after a later publication. Each call
// takes its own observation snapshot and query budget from the caller.
func (p *PreparedOptions) NewQuery(v View, limits QueryLimits) *Query {
	return p.opts.newQuery(v, limits)
}

func (o *ReceiverOptions) newQuery(v View, limits QueryLimits) *Query {
	q := NewQuery(v, o.Metrics, limits)
	q.catalog = o.catalog
	q.singletons = o.singletons
	return q
}

// QuerySchemas returns the immutable schema snapshot used by a new query.
func (r *Receiver) QuerySchemas() map[string]MetricSchema {
	return r.queryOptions.Load().Metrics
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

type decodeWaiter struct {
	wake   chan struct{}
	length int64
	opts   *ReceiverOptions
	lease  decodeLease
}

func (d *decodeWaiter) signal() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// The caller owns the ledger lock and has checked D and J together.
func (b *ledger) claimDecode(reserved, needed int) decodeLease {
	b.private(decodeStage, reserved)
	b.promise(decodeStage, needed-reserved)
	b.claimReceipt()
	b.commit(decodeStage, metadataStage)
	return decodeLease{b: b, bytes: reserved, promised: needed - reserved, receipt: true}
}

// A single handoff can populate several available decoder slots. Otherwise
// each waking goroutine must be scheduled before the next one can run.
// Grant only a contiguous prefix, under the same locks and admission rules
// as acquire. Leave unknown lengths, pressure and reload errors to the
// ordinary head waiter. No eviction, borrowing or I/O in this loop.
func (r *Receiver) grantDecoders() {
	b := r.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	for range min(8, r.opts.DecodeConcurrency-r.inflight) {
		e := r.pending.Front()
		if e == nil {
			break
		}
		d := e.Value.(*decodeWaiter)
		if d.length < 0 || d.length > int64(min(r.opts.MaxCompressedBytes, r.limits.DecodeBytes)) {
			break
		}
		reserved := int(d.length)
		needed, receipt := b.decodeFootprint(reserved), b.receiptCost()
		if needed > b.goal(decodeStage)-b.accounts[decodeStage].used() ||
			max(0, needed-b.gap(decodeStage))+max(0, receipt-b.gap(metadataStage)) > max(0, b.free()) ||
			receipt != 0 && !b.permit(metadataStage, receipt, false) || !b.permit(decodeStage, needed, false) {
			break
		}
		d.opts, d.lease = r.opts, b.claimDecode(reserved, needed)
		r.inflight++
		r.leaveDecodeQueue(e, reserved)
		if r.metrics != nil {
			r.metrics.decoderGrants.Inc()
		}
		d.signal()
	}
}

func (r *Receiver) leaveDecodeQueue(entry *list.Element, reserved int) {
	r.waiters--
	r.waitingBytes -= reserved
	r.budget.queuedDecoders.Add(-1)
	r.pending.Remove(entry)
}

// Called with r.mu held. Unreserved waiters cannot overtake the head.
func (r *Receiver) wakeAdmissions() {
	if r.limits.ParallelParts && r.pending.Len() > 1 && r.inflight < r.opts.DecodeConcurrency {
		r.grantDecoders()
		if r.inflight >= r.opts.DecodeConcurrency {
			return
		}
	}
	if head := r.pending.Front(); head != nil {
		head.Value.(*decodeWaiter).signal()
	}
}

func (r *Receiver) noteDecodePressure(cause string) {
	if r.metrics != nil {
		r.metrics.decodeBlocked.WithLabelValues(cause).Inc()
	}
}

func (r *Receiver) decodeError(w http.ResponseWriter, err error, stage string) {
	if errors.Is(err, ErrTooLarge) && stage == "columns" {
		r.reject(w, "too_large", err.Error(), http.StatusRequestEntityTooLarge)
		return
	}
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
	var queued *decodeWaiter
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
				lease := b.claimDecode(reserved, needed)
				b.mu.Unlock()
				r.inflight++
				return opts, lease, nil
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
			if r.waiters >= r.limits.DecodeWaiters || reserved > r.limits.DecodeBytes-r.waitingBytes {
				r.budget.endWait(waiting)
				r.noteDecodePressure("waiting_limit")
				return nil, decodeLease{}, ErrBusy
			}
			if r.metrics != nil {
				defer r.metrics.trackDecoder(reserved)()
			}
			r.waiters++
			r.waitingBytes += reserved
			r.budget.queuedDecoders.Add(1)
			timer = time.NewTimer(r.limits.DecodeWait)
			queued = &decodeWaiter{wake: make(chan struct{}, 1), length: length}
			entry = r.pending.PushBack(queued)
			defer func() {
				timer.Stop()
				if queued.opts != nil {
					return
				}
				head := r.pending.Front() == entry
				r.leaveDecodeQueue(entry, reserved)
				if head && r.inflight < r.opts.DecodeConcurrency {
					r.wakeAdmissions()
				}
			}()
		}
		r.mu.Unlock()
		if pressure {
			r.budget.waitForCapacity(1)
		}
		var err error
		select {
		case <-queued.wake:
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
		if queued.opts != nil {
			// Cancellation and the deadline may win after a lease has
			// been granted but before this waiter reacquires r.mu.
			if err == nil {
				err = ctx.Err()
			}
			if err == nil {
				return queued.opts, queued.lease, nil
			}
			queued.lease.release()
			r.inflight--
			r.wakeAdmissions()
		}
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
	records, err := decodeV2Records(req.Context(), decoded, opts, &lease, charge)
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
