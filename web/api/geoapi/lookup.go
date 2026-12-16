// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geoapi

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/queryservice"
	readv1 "github.com/prometheus/prometheus/geo/readpb/v1"
)

const (
	lookupType     = "application/vnd.geoprometheus.lookup.v1+protobuf"
	streamType     = "application/vnd.geoprometheus.lookup.v1-stream"
	maxLookupBytes = 128 << 10
)

// Keep at most one idle workspace per query slot, capped at 32. A full
// list never delays a client. A session has its own private workspace.
type lookupBuffers chan *geo.LookupBuffer

func (b lookupBuffers) get() *geo.LookupBuffer {
	select {
	case buf := <-b:
		return buf
	default:
		return new(geo.LookupBuffer)
	}
}

func (b lookupBuffers) put(buf *geo.LookupBuffer) {
	select {
	case b <- buf:
	default:
	}
}

// A session has the same lifetime and deadlines as a regular HTTP query.
// Idle streams have a separate, bounded allowance. Each evaluation must
// acquire an ordinary query slot, then open its own, current snapshot.
func serveLookup(w http.ResponseWriter, r *http.Request, s *queryservice.Service, slots, streams chan struct{}, buffers lookupBuffers, stream bool) {
	ctx, cancel, limits := s.Begin(r.Context())
	defer cancel()
	limit := slots
	if stream {
		limit = streams
	}
	select {
	case limit <- struct{}{}:
		defer func() { <-limit }()
	case <-ctx.Done():
		queryError(w, ctx.Err())
		return
	}
	if err := ctx.Err(); err != nil {
		queryError(w, err)
		return
	}
	controller := http.NewResponseController(w)
	deadline, _ := ctx.Deadline()
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
	defer func() {
		_ = controller.SetReadDeadline(time.Time{})
		_ = controller.SetWriteDeadline(time.Time{})
	}()
	if stream {
		if r.ProtoMajor == 1 {
			if err := controller.EnableFullDuplex(); err != nil {
				writeError(w, http.StatusNotImplemented, "unavailable", "full duplex HTTP is unavailable")
				return
			}
		}
		w.Header().Set("Content-Type", streamType)
		w.Header().Set("Cache-Control", "no-store")
		if controller.Flush() != nil {
			return
		}
		session := lookupSession{s: s, ctx: ctx, limits: limits, slots: slots, controller: controller, w: w}
		session.serve(r.Body)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxLookupBytes))
	if err != nil {
		var limit *http.MaxBytesError
		switch {
		case errors.As(err, &limit):
			writeError(w, http.StatusRequestEntityTooLarge, "bad_data", "lookup exceeds 128 KiB")
		case errors.Is(err, os.ErrDeadlineExceeded):
			queryError(w, context.DeadlineExceeded)
		default:
			writeError(w, http.StatusBadRequest, "bad_data", err.Error())
		}
		return
	}
	var input lookupInput
	buf := buffers.get()
	defer buffers.put(buf)
	result, err := input.evaluate(ctx, s, limits, raw, buf)
	if err != nil {
		queryError(w, err)
		return
	}
	defer result.Release()
	w.Header().Set("Content-Type", lookupType)
	w.Header().Set("Content-Length", strconv.Itoa(result.Len()))
	_, _ = result.WriteTo(w)
}

// Each turn starts with a zero request. Keep space for a few repeated
// values but release the strings, optional fields and any overflow slice
// before waiting for the next frame, even on a partial decode.
type lookupInput struct {
	req    readv1.LookupRequest
	values [8]string
}

func (in *lookupInput) evaluate(ctx context.Context, s *queryservice.Service, limits queryservice.Limits, raw []byte, buf *geo.LookupBuffer) (*geo.EncodedResult, error) {
	in.req.Values = in.values[:0]
	defer func() {
		in.req.Reset()
		clear(in.values[:])
	}()
	// Merge preserves the empty slice supplied above. No fields from
	// a previous statement survive Reset.
	opts := proto.UnmarshalOptions{Merge: true, DiscardUnknown: true, RecursionLimit: 8}
	if err := opts.Unmarshal(raw, &in.req); err != nil {
		return nil, fmt.Errorf("%w: invalid lookup protobuf", geo.ErrInvalidArgument)
	}
	return s.Lookup(ctx, &in.req, limits, buf)
}

type lookupSession struct {
	s          *queryservice.Service
	ctx        context.Context
	limits     queryservice.Limits
	slots      chan struct{}
	controller *http.ResponseController
	w          http.ResponseWriter
	header     [4]byte
	input      lookupInput
	buf        geo.LookupBuffer
}

// Both directions use a four-byte big-endian length followed by one
// protobuf message. The HTTP chunk boundaries are independent of frames.
// Bad framing ends the stream. A failed statement returns its own error
// frame and cannot leak a successful prefix or latch a previous snapshot.
func (s *lookupSession) serve(body io.Reader) {
	// The common single-chunk turn needs only one HTTP body read.
	// A split or batched frame must work identically. Never retain a
	// large request buffer for the lifetime of the stream.
	reader := bufio.NewReaderSize(body, 2048)
	for s.ctx.Err() == nil {
		if _, err := io.ReadFull(reader, s.header[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(s.header[:])
		if n > maxLookupBytes {
			_ = s.failure(http.StatusRequestEntityTooLarge, "lookup exceeds 128 KiB")
			return
		}
		small := int(n) <= reader.Size()
		var raw []byte
		var err error
		if small {
			raw, err = reader.Peek(int(n))
		} else {
			raw = make([]byte, n)
			_, err = io.ReadFull(reader, raw)
		}
		if err != nil {
			return
		}
		// The loop and the per-frame query both check cancellation.
		// Only contend on the context and slot queues together if all
		// ordinary query slots are occupied.
		select {
		case s.slots <- struct{}{}:
		default:
			select {
			case <-s.ctx.Done():
				return
			case s.slots <- struct{}{}:
			}
		}
		err = s.turn(raw)
		<-s.slots
		if err != nil {
			return
		}
		if small {
			_, _ = reader.Discard(int(n)) // Already buffered by Peek.
		}
	}
}

func (s *lookupSession) turn(raw []byte) error {
	result, err := s.input.evaluate(s.ctx, s.s, s.limits, raw, &s.buf)
	if err != nil {
		code := http.StatusUnprocessableEntity
		switch {
		case errors.Is(err, geo.ErrInvalidArgument):
			code = http.StatusBadRequest
		case errors.Is(err, context.DeadlineExceeded):
			code = http.StatusServiceUnavailable
		case errors.Is(err, context.Canceled):
			code = 499
		}
		return s.failure(code, err.Error())
	}
	defer result.Release()
	binary.BigEndian.PutUint32(s.header[:], uint32(result.Len()))
	if _, err = s.w.Write(s.header[:]); err != nil {
		return err
	}
	if _, err = result.WriteTo(s.w); err != nil {
		return err
	}
	return s.controller.Flush()
}

func (s *lookupSession) failure(status int, message string) error {
	frame, err := proto.MarshalOptions{}.MarshalAppend(s.header[:], &readv1.LookupResponse{Error: message, StatusCode: uint32(status)})
	if err != nil {
		return err
	}
	binary.BigEndian.PutUint32(frame, uint32(len(frame)-4))
	if _, err = s.w.Write(frame); err != nil {
		return err
	}
	return s.controller.Flush()
}
