// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.uber.org/atomic"

	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/geo"
	"github.com/prometheus/prometheus/geo/queryservice"
)

// geoService owns the receiver and waits for in-flight requests before releasing the store.
type geoService struct {
	ctx       context.Context
	stop      context.CancelFunc
	inFlight  sync.RWMutex
	store     *geo.Store
	receiver  *geo.Receiver
	queryCost atomic.Pointer[config.GlobalConfig]
}

func openGeoService(ctx context.Context, dir, tsdbDir string, storeOpts geo.StoreOptions, receiverOpts geo.ReceiverOptions) (*geoService, error) {
	if err := checkGeoStoragePaths(dir, tsdbDir); err != nil {
		return nil, err
	}
	store, err := geo.Open(dir, storeOpts)
	if err != nil {
		return nil, err
	}
	receiver, err := geo.NewReceiver(store, receiverOpts)
	if err != nil {
		return nil, errors.Join(err, store.Close())
	}
	lifetime, stop := context.WithCancel(ctx)
	return &geoService{ctx: lifetime, stop: stop, store: store, receiver: receiver}, nil
}

func checkGeoStoragePaths(dir, tsdbDir string) error {
	geoPath, err := resolveStoragePath(dir)
	if err != nil {
		return err
	}
	tsdbPath, err := resolveStoragePath(tsdbDir)
	if err != nil {
		return err
	}
	for _, pair := range [][2]string{{geoPath, tsdbPath}, {tsdbPath, geoPath}} {
		if rel, err := filepath.Rel(pair[0], pair[1]); err == nil && filepath.IsLocal(rel) {
			return fmt.Errorf("GeoStore directory %q and TSDB directory %q must be separate and must not overlap", dir, tsdbDir)
		}
	}
	return nil
}

// resolveStoragePath resolves symlinks in existing parent directories even on first startup.
func resolveStoragePath(dir string) (string, error) {
	if dir == "" {
		return "", errors.New("storage directory must not be empty")
	}
	path, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	existing := path
	for {
		_, err := os.Lstat(existing)
		if err == nil {
			break
		}
		parent := filepath.Dir(existing)
		if !errors.Is(err, os.ErrNotExist) || parent == existing {
			return "", err
		}
		existing = parent
	}
	resolved, err := filepath.EvalSymlinks(existing)
	if err != nil {
		return "", err
	}
	suffix, err := filepath.Rel(existing, path)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolved, suffix), nil
}

func (s *geoService) query() *geo.Query {
	return geo.NewQuery(s.store.Snapshot(), s.receiver.QuerySchemas(), geo.DefaultQueryLimits())
}

// limits returns the same current ceilings used by the shared engine.
func (s *geoService) limits(cfg *flagConfig) func() queryservice.Limits {
	return func() queryservice.Limits {
		l := queryservice.Limits{Timeout: time.Duration(cfg.queryTimeout), MaxSamples: cfg.queryMaxSamples}
		if c := s.queryCost.Load(); c != nil {
			l.MaxSeries, l.MaxSamplesRead = c.QueryMaxSeries, c.QueryMaxSamplesRead
			if c.QueryMaxDuration > 0 {
				l.Timeout = time.Duration(c.QueryMaxDuration)
			}
		}
		return l
	}
}

// ruleContext protects the store for one whole rule evaluation, including all stages.
func (s *geoService) ruleContext(parent context.Context) (context.Context, func()) {
	s.inFlight.RLock()
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(s.ctx, cancel)
	if s.ctx.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stop()
		cancel()
		s.inFlight.RUnlock()
	}
}

func (s *geoService) withLifetime(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.inFlight.RLock()
		defer s.inFlight.RUnlock()
		if s.ctx.Err() != nil {
			http.Error(w, "Geo service is stopping", http.StatusServiceUnavailable)
			return
		}

		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		stopped := make(chan struct{})
		stop := context.AfterFunc(s.ctx, func() {
			cancel()
			// Release clients stalled on either a write upload or a geometry response.
			controller := http.NewResponseController(w)
			now := time.Now()
			_ = controller.SetReadDeadline(now)
			_ = controller.SetWriteDeadline(now)
			close(stopped)
		})
		defer func() {
			if !stop() {
				<-stopped
			}
		}()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Drain active readers and writers before releasing the store.
func (s *geoService) close() error {
	s.stop()
	s.inFlight.Lock()
	defer s.inFlight.Unlock()
	return s.store.Close()
}
