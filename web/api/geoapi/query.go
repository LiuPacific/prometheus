// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package geoapi serves geometry results on the Geo HTTP API.
package geoapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
)

const maxRequestBytes = 1 << 20

// NewQueryHandler constructs the geometry endpoint. Each request uses one read view.
func NewQueryHandler(p parser.Parser, open func() *geo.Query, timeout time.Duration, concurrency int, engine promql.QueryEngine, queryable storage.Queryable) http.Handler {
	slots := make(chan struct{}, max(1, concurrency))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, http.StatusMethodNotAllowed, "bad_data", "expected POST")
			return
		}
		contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || contentType != "application/json" {
			writeError(w, http.StatusUnsupportedMediaType, "bad_data", "expected application/json")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-ctx.Done():
			queryError(w, ctx.Err())
			return
		}
		body := struct {
			Query string `json:"query"`
			Time  string `json:"time"`
		}{}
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
		t, err := time.Parse(time.RFC3339Nano, body.Time)
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_data", "time must be an RFC 3339 timestamp with a time zone")
			return
		}
		expr, err := p.ParseExpr(body.Query)
		if err != nil {
			writeError(w, http.StatusBadRequest, "bad_data", err.Error())
			return
		}
		data, notes, err := evaluateMap(ctx, body.Query, expr, t, open, engine, queryable)
		if err != nil {
			queryErrorWithNotes(w, err, notes)
			return
		}
		out, err := json.Marshal(struct {
			Status string `json:"status"`
			Data   any    `json:"data"`
			queryNotes
		}{"success", data, notes})
		if err != nil {
			queryError(w, err)
			return
		}
		if len(out) > geo.DefaultQueryLimits().MaxBytes {
			queryError(w, geo.ErrQueryLimit)
			return
		}
		_ = controller.SetWriteDeadline(deadline)
		defer func() { _ = controller.SetWriteDeadline(time.Time{}) }()
		if err := ctx.Err(); err != nil {
			queryError(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(out)
	})
}

type queryNotes struct {
	Warnings []string `json:"warnings,omitempty"`
	Infos    []string `json:"infos,omitempty"`
}

func queryError(w http.ResponseWriter, err error) { queryErrorWithNotes(w, err, queryNotes{}) }

func queryErrorWithNotes(w http.ResponseWriter, err error, notes queryNotes) {
	status, typ := http.StatusInternalServerError, "internal"
	switch {
	case errors.Is(err, errMapExpression):
		status, typ = http.StatusBadRequest, "bad_data"
	case errors.Is(err, context.Canceled):
		status, typ = http.StatusServiceUnavailable, "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		status, typ = http.StatusServiceUnavailable, "timeout"
	case errors.Is(err, geo.ErrQuery), errors.Is(err, geo.ErrQueryLimit):
		status, typ = http.StatusUnprocessableEntity, "execution"
	}
	writeErrorWithNotes(w, status, typ, err.Error(), notes)
}

func writeError(w http.ResponseWriter, status int, typ, message string) {
	writeErrorWithNotes(w, status, typ, message, queryNotes{})
}

func writeErrorWithNotes(w http.ResponseWriter, status int, typ, message string, notes queryNotes) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Status  string `json:"status"`
		Type    string `json:"errorType"`
		Message string `json:"error"`
		queryNotes
	}{"error", typ, message, notes})
}
