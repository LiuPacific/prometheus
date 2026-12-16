// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package geoapi serves ordinary, spatial, and mixed queries on the Geo HTTP API.
package geoapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/prometheus/common/model"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/queryservice"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/util/httputil"
	v1 "github.com/prometheus/prometheus/web/api/v1"
)

const maxRequestBytes = 1 << 20

// NewQueryHandler serves JSON queries and typed binary lookups. The caller guards
// the lifetime of the underlying service while the request is in flight.
func NewQueryHandler(s *queryservice.Service, concurrency int) http.Handler {
	slots := make(chan struct{}, max(1, concurrency))
	streams := make(chan struct{}, cap(slots))
	buffers := make(lookupBuffers, min(cap(slots), 32))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, http.StatusMethodNotAllowed, "bad_data", "expected POST")
			return
		}
		contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err == nil && (contentType == lookupType || contentType == streamType) {
			serveLookup(w, r, s, slots, streams, buffers, contentType == streamType)
			return
		}
		if err != nil || contentType != "application/json" {
			writeError(w, http.StatusUnsupportedMediaType, "bad_data", "expected application/json or Geo lookup v1")
			return
		}
		ctx, cancel, limits := s.Begin(r.Context())
		defer cancel()
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-ctx.Done():
			queryError(w, ctx.Err())
			return
		}
		var body queryRequest
		deadline, _ := ctx.Deadline()
		controller := http.NewResponseController(w)
		_ = controller.SetReadDeadline(deadline)
		defer func() { _ = controller.SetReadDeadline(time.Time{}) }()
		if err := ctx.Err(); err != nil {
			queryError(w, err)
			return
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBytes))
		decoder.DisallowUnknownFields()
		err = decoder.Decode(&body)
		if err == nil {
			if trailing := decoder.Decode(new(json.RawMessage)); !errors.Is(trailing, io.EOF) {
				if trailing == nil {
					trailing = errors.New("expected one JSON object")
				}
				err = trailing
			}
		}
		if err != nil {
			var oversized *http.MaxBytesError
			switch {
			case ctx.Err() != nil:
				queryError(w, ctx.Err())
			case errors.Is(err, os.ErrDeadlineExceeded):
				queryError(w, context.DeadlineExceeded)
			case errors.As(err, &oversized):
				writeError(w, http.StatusRequestEntityTooLarge, "bad_data", "query request exceeds 1 MiB")
			default:
				writeError(w, http.StatusBadRequest, "bad_data", err.Error())
			}
			return
		}
		start, end, step, err := body.interval()
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_data", err.Error())
			return
		}
		buf := buffers.get()
		defer buffers.put(buf)
		result, err := s.EvaluateHTTP(ctx, body.Query, start, end, step, limits, queryservice.HTTPOptions{
			Buffer: buf,
			WithOrigin: func(ctx context.Context) context.Context {
				return httputil.ContextFromRequest(ctx, r)
			},
		})
		if result.StaticVersion != "" {
			w.Header().Set("X-Geo-Static-Version", result.StaticVersion)
		}
		if err != nil {
			numericError(w, err, result.Notes)
			return
		}
		defer result.Close()
		var out []byte
		if result.Geometry != nil || result.Static != nil {
			var data any = result.Static
			if result.Geometry != nil {
				data = struct {
					*geo.GeometryResult
					EvaluationMS int64 `json:"evaluation_ms"`
				}{result.Geometry, start.UnixMilli()}
			}
			out, err = json.Marshal(struct {
				Status string `json:"status"`
				Data   any    `json:"data"`
				queryservice.Notes
			}{"success", data, result.Notes})
			if len(out) > geo.DefaultQueryLimits().MaxBytes {
				queryError(w, geo.ErrQueryLimit)
				return
			}
		} else if result.JSON == nil {
			out, err = (v1.JSONCodec{}).Encode(&v1.Response{
				Status: "success", Data: &v1.QueryData{ResultType: result.Value.Type(), Result: result.Value},
				Warnings: result.Warnings, Infos: result.Infos,
			})
		}
		if err != nil {
			writeError(w, http.StatusInternalServerError, "internal", err.Error())
			return
		}
		if err = ctx.Err(); err != nil {
			numericError(w, err, result.Notes)
			return
		}
		_ = controller.SetWriteDeadline(deadline)
		defer func() { _ = controller.SetWriteDeadline(time.Time{}) }()
		w.Header().Set("Content-Type", "application/json")
		if result.JSON != nil {
			w.Header().Set("Content-Length", strconv.Itoa(result.JSON.Len()))
			_, _ = result.JSON.WriteTo(w)
			return
		}
		_, _ = w.Write(out)
	})
}

// A supplied time field must be a non-empty JSON string. Rejecting null and
// empty fields also prevents them from silently selecting the other query mode.
type timeField string

func (f *timeField) UnmarshalJSON(raw []byte) error {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	if value == "" {
		return errors.New("time fields must be non-empty strings")
	}
	*f = timeField(value)
	return nil
}

type queryRequest struct {
	Query string    `json:"query"`
	Time  timeField `json:"time"`
	Start timeField `json:"start"`
	End   timeField `json:"end"`
	Step  timeField `json:"step"`
}

func (r queryRequest) interval() (start, end time.Time, step time.Duration, err error) {
	if r.Time != "" {
		if r.Start != "" || r.End != "" || r.Step != "" {
			return start, end, 0, errors.New("time and range parameters cannot be combined")
		}
		start, err = parseTime(r.Time)
		return start, start, 0, err
	}
	if r.Start == "" || r.End == "" || r.Step == "" {
		return start, end, 0, errors.New("supply time for an instant query or start, end and step for a range query")
	}
	if start, err = parseTime(r.Start); err != nil {
		return start, end, 0, err
	}
	if end, err = parseTime(r.End); err != nil {
		return start, end, 0, err
	}
	d, err := model.ParseDuration(string(r.Step))
	if err != nil || time.Duration(d) < time.Millisecond {
		return start, end, 0, errors.New("step must be a Prometheus duration of at least one millisecond")
	}
	step = time.Duration(d)
	switch {
	case end.Before(start):
		return start, end, 0, errors.New("end must not precede start")
	case (end.UnixMilli()-start.UnixMilli())/step.Milliseconds() > 11000:
		return start, end, 0, errors.New("range exceeds maximum resolution of 11,000 points per timeseries")
	default:
		return start, end, step, nil
	}
}

func parseTime(value timeField) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, string(value))
	if err != nil {
		return time.Time{}, fmt.Errorf("expected an RFC 3339 timestamp with a time zone: %w", err)
	}
	return t, nil
}

// Map errors from either engine to the query API categories.
func numericError(w http.ResponseWriter, err error, notes queryservice.Notes) {
	var canceled promql.ErrQueryCanceled
	var timeout promql.ErrQueryTimeout
	var seriesLimit promql.ErrTooManySeries
	var readsLimit promql.ErrTooManySamplesRead
	var storageErr promql.ErrStorage
	switch {
	case errors.As(err, &canceled), errors.Is(err, context.Canceled):
		writeErrorWithNotes(w, 499, "canceled", err.Error(), notes)
	case errors.As(err, &timeout), errors.Is(err, context.DeadlineExceeded):
		writeErrorWithNotes(w, http.StatusServiceUnavailable, "timeout", err.Error(), notes)
	case errors.Is(err, tsdb.ErrNotReady):
		// v1 labels a not-ready storage error unavailable and uses its
		// default 500; the shared readiness middleware normally returns 503
		// before either HTTP handler starts.
		writeErrorWithNotes(w, http.StatusInternalServerError, "unavailable", err.Error(), notes)
	case errors.Is(err, queryservice.ErrBadData), errors.Is(err, geo.ErrInvalidArgument):
		writeErrorWithNotes(w, http.StatusBadRequest, "bad_data", err.Error(), notes)
	case errors.As(err, &seriesLimit), errors.As(err, &readsLimit):
		writeErrorWithNotes(w, http.StatusUnprocessableEntity, "cost_limit", err.Error(), notes)
	case errors.As(err, &storageErr):
		writeErrorWithNotes(w, http.StatusInternalServerError, "internal", err.Error(), notes)
	default:
		writeErrorWithNotes(w, http.StatusUnprocessableEntity, "execution", err.Error(), notes)
	}
}

func queryError(w http.ResponseWriter, err error) {
	numericError(w, err, queryservice.Notes{})
}

func writeError(w http.ResponseWriter, status int, typ, message string) {
	writeErrorWithNotes(w, status, typ, message, queryservice.Notes{})
}

func writeErrorWithNotes(w http.ResponseWriter, status int, typ, message string, notes queryservice.Notes) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Status  string `json:"status"`
		Type    string `json:"errorType"`
		Message string `json:"error"`
		queryservice.Notes
	}{"error", typ, message, notes})
}
