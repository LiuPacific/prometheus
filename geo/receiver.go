// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/golang/snappy"
	"github.com/prometheus/common/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo/writepb"
)

const (
	messageName = "geoprometheus.write.v1.Request"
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
	MaxCompressedBytes  int                     `yaml:"max_compressed_bytes,omitempty"`
	MaxDecodedBytes     int                     `yaml:"max_decoded_bytes,omitempty"`
	MaxObservationBytes int                     `yaml:"max_observation_bytes,omitempty"`
	MaxObservations     int                     `yaml:"max_observations,omitempty"`
	MaxMembers          int                     `yaml:"max_members,omitempty"`
	DecodeConcurrency   int                     `yaml:"decode_concurrency,omitempty"`
	DecodeBudgetBytes   int                     `yaml:"decode_budget_bytes,omitempty"`
	Metrics             map[string]MetricSchema `yaml:"metrics,omitempty"`
}

// DefaultReceiverOptions supplies bounded starting limits for Geo Remote Write.
func DefaultReceiverOptions() ReceiverOptions {
	return ReceiverOptions{
		MaxCompressedBytes: 4 << 20, MaxDecodedBytes: 16 << 20, MaxObservationBytes: 8 << 20,
		MaxObservations: 10000, MaxMembers: 100000, DecodeConcurrency: 4, DecodeBudgetBytes: 64 << 20,
	}
}

// Validate checks the receiver limits and the field declarations shared by a metric's series.
func (o ReceiverOptions) Validate() error {
	if o.MaxCompressedBytes <= 0 || o.MaxDecodedBytes <= 0 || o.MaxObservationBytes <= 0 ||
		o.MaxObservations <= 0 || o.MaxMembers <= 0 || o.DecodeConcurrency <= 0 || o.DecodeBudgetBytes <= 0 {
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
		Write(context.Context, []Record) error
	}
	mu       sync.Mutex
	opts     *ReceiverOptions
	inflight int
	bytes    int
}

// NewReceiver constructs a receiver backed by the local store.
func NewReceiver(store *Store, opts ReceiverOptions) (*Receiver, error) {
	r := &Receiver{store: store, metrics: store.metrics}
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
	opts.Metrics = maps.Clone(opts.Metrics)
	for name, schema := range opts.Metrics {
		if schema.MaxAge != nil {
			age := *schema.MaxAge
			schema.MaxAge = &age
		}
		schema.IdentityLabels = slices.Clone(schema.IdentityLabels)
		schema.PointAttributes = maps.Clone(schema.PointAttributes)
		schema.ObservationAttributes = maps.Clone(schema.ObservationAttributes)
		opts.Metrics[name] = schema
	}
	r.mu.Lock()
	r.opts = &opts
	r.mu.Unlock()
	return nil
}

// QuerySchemas returns the immutable schema snapshot used by a new query.
func (r *Receiver) QuerySchemas() map[string]MetricSchema {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.opts.Metrics
}

func (r *Receiver) acquire(length int64) (*ReceiverOptions, int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	opts := r.opts
	if length > int64(opts.MaxCompressedBytes) {
		return nil, 0, ErrTooLarge
	}
	reserved := opts.MaxCompressedBytes
	if length >= 0 {
		reserved = int(length)
	}
	if r.inflight >= opts.DecodeConcurrency || reserved > opts.DecodeBudgetBytes-r.bytes {
		return nil, 0, ErrBusy
	}
	r.inflight++
	r.bytes += reserved
	return opts, reserved, nil
}

// ServeHTTP verifies the complete request before handing observations to the store.
func (r *Receiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		r.reject(w, "method", "expected POST", http.StatusMethodNotAllowed)
		return
	}
	mediaType, params, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/x-protobuf" || params["proto"] != messageName ||
		!strings.EqualFold(strings.TrimSpace(req.Header.Get("Content-Encoding")), "snappy") {
		r.reject(w, "media_type", "expected Snappy block-compressed "+messageName, http.StatusUnsupportedMediaType)
		return
	}
	opts, reserved, err := r.acquire(req.ContentLength)
	if err != nil {
		r.writeError(w, err, "decode_busy")
		return
	}
	defer func() {
		r.mu.Lock()
		r.bytes -= reserved
		r.inflight--
		r.mu.Unlock()
	}()

	// For a known Content-Length, bound the read by the reservation as well.
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, int64(reserved)))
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
	r.mu.Lock()
	if n > r.opts.DecodeBudgetBytes-r.bytes {
		r.mu.Unlock()
		r.writeError(w, ErrBusy, "decode_busy")
		return
	}
	r.bytes += n
	reserved += n
	r.mu.Unlock()

	decoded, err := snappy.Decode(nil, body)
	if err != nil {
		r.reject(w, "bad_data", "invalid Snappy block", http.StatusBadRequest)
		return
	}
	records, err := decodeRecords(decoded, opts)
	if err != nil {
		if errors.Is(err, ErrTooLarge) || errors.Is(err, ErrConflict) {
			r.writeError(w, err, "decode_busy")
		} else {
			r.reject(w, "bad_data", err.Error(), http.StatusBadRequest)
		}
		return
	}
	if err := r.store.Write(req.Context(), records); err != nil {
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

// visitMessages validates the wire framing and visits the specified length-delimited
// field before allocating objects for repeated messages.
func visitMessages(data []byte, field protowire.Number, visit func([]byte) error) error {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		data = data[n:]
		if num == field && typ == protowire.BytesType {
			value, consumed := protowire.ConsumeBytes(data)
			if consumed < 0 {
				return protowire.ParseError(consumed)
			}
			if err := visit(value); err != nil {
				return err
			}
			data = data[consumed:]
		} else {
			consumed := protowire.ConsumeFieldValue(num, typ, data)
			if consumed < 0 {
				return protowire.ParseError(consumed)
			}
			data = data[consumed:]
		}
	}
	return nil
}

func decodeRecords(data []byte, opts *ReceiverOptions) ([]Record, error) {
	var records []Record
	type observationKey struct {
		series string
		time   int64
	}
	seen := make(map[observationKey][]byte)
	err := visitMessages(data, 6, func(rawSeries []byte) error {
		// Check wire lengths and counts before expanding repeated fields into Go objects.
		count := 0
		err := visitMessages(rawSeries, 2, func(rawObs []byte) error {
			count++
			if count > opts.MaxObservations-len(records) || len(rawObs) > opts.MaxObservationBytes {
				return ErrTooLarge
			}
			members := 0
			return visitMessages(rawObs, 4, func(rawScan []byte) error {
				return visitMessages(rawScan, 1, func([]byte) error {
					members++
					if members > opts.MaxMembers {
						return ErrTooLarge
					}
					return nil
				})
			})
		})
		if err != nil {
			return err
		}
		if count == 0 {
			return errors.New("geo series has no observations")
		}
		var series writepb.Series
		if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(rawSeries, &series); err != nil {
			return fmt.Errorf("invalid Geo series: %w", err)
		}
		metric := series.Labels[model.MetricNameLabel]
		schema, ok := opts.Metrics[metric]
		if !ok {
			return fmt.Errorf("undeclared Geo metric %q", metric)
		}
		for name := range series.Labels {
			if !model.UTF8Validation.IsValidLabelName(name) {
				return errors.New("invalid Geo label name")
			}
		}
		// encoding/json sorts the map's string keys.
		labels, err := json.Marshal(series.Labels)
		if err != nil {
			return err
		}
		key := string(labels)
		for i, obs := range series.Observations {
			record, err := observationRecord(key, schema, obs)
			if err != nil {
				return fmt.Errorf("metric %q, observation %d: %w", metric, i, err)
			}
			id := observationKey{series: key, time: record.Time}
			if prior, exists := seen[id]; exists && !bytes.Equal(prior, record.Body) {
				return fmt.Errorf("%w: series %s, time %d", ErrConflict, key, record.Time)
			}
			seen[id] = record.Body
			records = append(records, record)
		}
		return nil
	})
	if err == nil && len(records) == 0 {
		err = errors.New("empty Geo write request")
	}
	return records, err
}

func observationRecord(series string, schema MetricSchema, obs *writepb.Observation) (Record, error) {
	if obs.TimestampMs == nil {
		return Record{}, errors.New("missing observation timestamp_ms")
	}
	if err := validateAttributes(obs.Attrs, schema.ObservationAttributes, true); err != nil {
		return Record{}, err
	}
	crs := schema.DefaultCRS
	if attr := obs.Attrs["crs"]; attr != nil {
		crs = attr.GetText()
	}
	switch geom := obs.Geometry.(type) {
	case *writepb.Observation_Point:
		if schema.Geometry != "point" {
			return Record{}, errors.New("point supplied for a multipoint metric")
		}
		if err := validatePoint(geom.Point, schema.PointAttributes); err != nil {
			return Record{}, err
		}
	case *writepb.Observation_Multipoint:
		if schema.Geometry != "multipoint" {
			return Record{}, errors.New("multipoint supplied for a point metric")
		}
		for _, point := range geom.Multipoint.Points {
			if err := validatePoint(point, schema.PointAttributes); err != nil {
				return Record{}, err
			}
		}
	default:
		return Record{}, errors.New("missing geometry")
	}
	body, err := (proto.MarshalOptions{Deterministic: true}).Marshal(obs)
	return Record{Series: series, Time: obs.GetTimestampMs(), Body: body, CRS: crs}, err
}

func validatePoint(p *writepb.Point, fields map[string]string) error {
	if p.X == nil || p.Y == nil ||
		math.IsNaN(*p.X) || math.IsInf(*p.X, 0) || math.IsNaN(*p.Y) || math.IsInf(*p.Y, 0) {
		return errors.New("point requires finite x and y")
	}
	// Canonicalize IEEE signed zero so numerically equal coordinates deduplicate.
	if *p.X == 0 {
		*p.X = 0
	}
	if *p.Y == 0 {
		*p.Y = 0
	}
	return validateAttributes(p.Attrs, fields, false)
}

func validateAttributes(attrs map[string]*writepb.Attribute, fields map[string]string, observation bool) error {
	for name, attr := range attrs {
		expected := fields[name]
		if observation && name == "crs" {
			expected = "string"
		}
		switch v := attr.GetValue().(type) {
		case *writepb.Attribute_Number:
			if expected == "float64" {
				if v.Number == 0 {
					v.Number = 0
				}
				continue
			}
		case *writepb.Attribute_Text:
			if expected == "string" {
				continue
			}
		}
		return fmt.Errorf("undeclared or incorrectly typed attribute %q", name)
	}
	return nil
}
