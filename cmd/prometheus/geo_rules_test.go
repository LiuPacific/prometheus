// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/geo/expr"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/rules"
	"github.com/prometheus/prometheus/util/teststorage"
)

func newGeoRuleManager(t *testing.T) (*geoRules, *rules.Manager, *config.Config) {
	t.Helper()
	st := teststorage.New(t)
	opts := &rules.ManagerOptions{
		AppendableV2: st, Queryable: st,
		NotifyFunc: func(context.Context, string, ...*rules.Alert) {},
		Parser:     expr.NewRuleParser(parser.Options{}),
		Logger:     promslog.NewNopLogger(),
	}
	r := new(geoRules)
	r.configure(opts)
	m := rules.NewManager(opts)
	go m.Run()
	t.Cleanup(m.Stop)
	cfg := config.DefaultConfig
	cfg.RuleFiles = []string{filepath.Join(t.TempDir(), "rules.yml")}
	return r, m, &cfg
}

func TestGeoRuleBatch(t *testing.T) {
	r, m, cfg := newGeoRuleManager(t)
	dir := filepath.Dir(cfg.RuleFiles[0])
	write := func(name, data string) string {
		t.Helper()
		file := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(file, []byte(data), 0o600))
		return file
	}
	const valid = "groups: [{name: fleet, rules: [{record: total, expr: 'geo_count(geo_tsdb(fleet, 1m))'}]}]"
	path := write("rules.yml", valid)
	a, b := write("a.rule", ""), write("b.rule", "")
	cfg.RuleFiles = []string{path, filepath.Join(dir, "*.rule"), a}
	batch, err := r.prepare(cfg)
	require.NoError(t, err)
	require.Equal(t, []string{path, a, b, a}, batch.files)
	require.False(t, batch.changed())
	c := write("c.rule", "")
	require.True(t, batch.changed())
	require.NoError(t, os.Remove(c))
	require.False(t, batch.changed())
	write("rules.yml", "groups: [{name: fleet, rules: [{record: invalid, expr: 'geo_tsdb(fleet)'}]}]")
	require.True(t, batch.changed())
	_, err = r.prepare(cfg)
	require.ErrorContains(t, err, path)

	// The validated file must still be used even after it is replaced on disk.
	query := func(context.Context, string, time.Time) (promql.Vector, error) { return nil, nil }
	require.NoError(t, r.update(t.Context(), m, cfg, "", batch, query, func() {}))
	group := m.RuleGroups()[0]
	require.Equal(t, path, group.File())
	require.Equal(t, "total", m.Rules()[0].Name())
	require.Nil(t, r.loading)

	// Exercise a failure inside Manager.Update before any group is replaced.
	batch.files = append(batch.files, "unprepared")
	err = r.update(t.Context(), m, cfg, "", batch, query, func() { t.Fatal("published a rejected batch") })
	require.Error(t, err)
	require.Same(t, group, m.RuleGroups()[0])
	require.Nil(t, r.loading)
	cfg.RuleFiles = []string{"["}
	_, err = r.prepare(cfg)
	require.ErrorIs(t, err, filepath.ErrBadPattern)
	cfg.RuleFiles = nil
	empty, err := r.prepare(cfg)
	require.NoError(t, err)
	require.NoError(t, r.update(t.Context(), m, cfg, "", empty, query, func() {}))
	require.Empty(t, m.RuleGroups())
}

func TestGeoRuleSwitch(t *testing.T) {
	for _, mode := range []string{"partial change", "busy then retry", "configuration only", "next tick imminent"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, m, cfg := newGeoRuleManager(t)
				const interval = 4 * time.Second
				cfg.GlobalConfig.EvaluationInterval = model.Duration(interval)
				prepare := func(first string) *ruleBatch {
					t.Helper()
					text := fmt.Sprintf(`groups:
- name: fleet
  rules:
  - record: first
    expr: %s
  - alert: StillActive
    expr: second
    for: 8s
    annotations:
      count: '{{ query "lookup" | first | value }}'
`, first)
					require.NoError(t, os.WriteFile(cfg.RuleFiles[0], []byte(text), 0o600))
					batch, err := r.prepare(cfg)
					require.NoError(t, err)
					return batch
				}
				type call struct {
					version int
					text    string
					at      time.Time
				}
				calls := make(chan call, 32)
				release := make(chan struct{})
				query := func(version int) rules.QueryFunc {
					return func(_ context.Context, text string, at time.Time) (promql.Vector, error) {
						calls <- call{version, text, at.UTC()}
						if version == 1 && text == "old" {
							select {
							case <-release:
							case <-t.Context().Done():
							}
						}
						return promql.Vector{{Metric: labels.EmptyLabels(), T: at.UnixMilli(), F: 1}}, nil
					}
				}
				// Force the first scheduled tick to precede receiver publication.
				var first time.Time
				old := prepare("old")
				err := r.update(t.Context(), m, cfg, "", old, query(1), func() {
					synctest.Wait()
					group := m.RuleGroups()[0]
					first = group.EvalTimestamp(time.Now().UnixNano()).Add(interval)
					time.Sleep(time.Until(first))
					synctest.Wait()
					require.True(t, r.running[group])
					require.Empty(t, calls)
				})
				require.NoError(t, err)
				synctest.Wait()
				original := m.RuleGroups()[0]
				require.Equal(t, call{1, "old", first}, <-calls)

				next := prepare("newer")
				published := 1
				update := func(b *ruleBatch, version int) error {
					return r.update(t.Context(), m, cfg, "", b, query(version), func() { published = version })
				}
				switch mode {
				case "configuration only":
					// Neither publication waits for the outstanding first query.
					time.Sleep(time.Millisecond)
					require.NoError(t, update(old, 2))
					require.NoError(t, update(old, 3))
					require.Same(t, original, m.RuleGroups()[0])
					require.Equal(t, first.Add(time.Millisecond), time.Now().UTC())
					require.Equal(t, first, r.applied[original].published.UTC())
					close(release)
				case "next tick imminent":
					close(release)
					synctest.Wait()
					time.Sleep(interval - time.Millisecond)
					require.NoError(t, update(next, 2))
					require.True(t, time.Now().After(first.Add(interval)))
				default:
					if mode == "busy then retry" {
						require.ErrorContains(t, update(next, 2), "retry")
						require.Same(t, original, m.RuleGroups()[0])
					}
					done := make(chan error, 1)
					go func() { done <- update(next, 2) }()
					synctest.Wait()
					require.Empty(t, done)
					require.Equal(t, 1, published)
					close(release)
					require.NoError(t, <-done)
					require.NotSame(t, original, m.RuleGroups()[0])
				}

				synctest.Wait()
				time.Sleep(time.Until(first.Add(2 * interval)))
				synctest.Wait()
				// The retained alert and its template execute once at every
				// original time slot, even across a replacement or two reloads.
				require.Len(t, calls, 8)
				for i := range 3 {
					at := first.Add(time.Duration(i) * interval)
					version, expr := 2, "newer"
					if mode == "configuration only" {
						version, expr = 3, "old"
					}
					if i == 0 || (mode == "next tick imminent" && i == 1) {
						version, expr = 1, "old"
					}
					if i != 0 {
						require.Equal(t, call{version, expr, at}, <-calls)
					}
					require.Equal(t, call{version, "second", at}, <-calls)
					require.Equal(t, call{version, "lookup", at.Truncate(time.Millisecond)}, <-calls)
				}
				if mode == "configuration only" {
					require.Equal(t, 3, published)
				} else {
					require.Equal(t, 2, published)
				}
				alerts := m.AlertingRules()[0].ActiveAlerts()
				require.Len(t, alerts, 1)
				require.Equal(t, first, alerts[0].ActiveAt)
				require.Equal(t, rules.StateFiring, alerts[0].State)
			})
		})
	}
}
