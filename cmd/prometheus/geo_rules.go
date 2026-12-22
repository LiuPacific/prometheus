// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/common/model"

	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/model/rulefmt"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/rules"
)

// Keep the original file names. They determine both group identity and time slots.
type ruleBatch struct {
	patterns []string
	files    []string
	digests  map[string][sha256.Size]byte
	contents map[string]*rulefmt.RuleGroups
}

func expandRuleFiles(patterns []string) ([]string, error) {
	var files []string
	for _, pattern := range patterns {
		matches, err := filepath.Glob(pattern)
		if err != nil {
			return nil, fmt.Errorf("expanding rule file pattern %q: %w", pattern, err)
		}
		files = append(files, matches...)
	}
	return files, nil
}

// Recheck both glob membership and the exact bytes parsed before the reload.
func (b *ruleBatch) changed() bool {
	files, err := expandRuleFiles(b.patterns)
	if err != nil || !slices.Equal(files, b.files) {
		return true
	}
	for file, digest := range b.digests {
		data, err := os.ReadFile(file)
		if err != nil || sha256.Sum256(data) != digest {
			return true
		}
	}
	return false
}

// geoRules has one reload caller. Only iteration callbacks run concurrently with it.
type geoRules struct {
	parser  parser.Parser
	logger  *slog.Logger
	loading map[string]*rulefmt.RuleGroups // Only during the synchronous Manager.Update.
	applied map[*rules.Group]appliedRuleGroup

	publishMu sync.Mutex
	query     rules.QueryFunc
	runningMu sync.Mutex
	running   map[*rules.Group]bool
}

type appliedRuleGroup struct {
	definition rulefmt.RuleGroup
	published  time.Time
}

type geoRuleQueryKey struct{}

func (r *geoRules) configure(opts *rules.ManagerOptions) {
	r.parser, r.logger = opts.Parser, opts.Logger
	r.running = make(map[*rules.Group]bool)
	opts.GroupLoader = r
	opts.QueryFunc = func(ctx context.Context, text string, at time.Time) (promql.Vector, error) {
		query, ok := ctx.Value(geoRuleQueryKey{}).(rules.QueryFunc)
		if !ok {
			return nil, errors.New("missing rule group query context")
		}
		return query(ctx, text, at)
	}
}

func (r *geoRules) prepare(cfg *config.Config) (*ruleBatch, error) {
	files, err := expandRuleFiles(cfg.RuleFiles)
	if err != nil {
		return nil, err
	}
	b := &ruleBatch{
		patterns: slices.Clone(cfg.RuleFiles),
		files:    files,
		digests:  make(map[string][sha256.Size]byte, len(files)),
		contents: make(map[string]*rulefmt.RuleGroups, len(files)),
	}
	for _, file := range files {
		if _, ok := b.contents[file]; ok {
			continue
		}
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		groups, errs := rulefmt.Parse(data, false, cfg.GlobalConfig.MetricNameValidationScheme, r.parser, r.logger)
		if len(errs) != 0 {
			return nil, fmt.Errorf("parsing rule file %q: %w", file, errors.Join(errs...))
		}
		b.contents[file] = groups
		b.digests[file] = sha256.Sum256(data)
	}
	return b, nil
}

// Load supplies the rules already validated with the candidate name validation scheme.
func (r *geoRules) Load(file string, _ bool, _ model.ValidationScheme) (*rulefmt.RuleGroups, []error) {
	groups, ok := r.loading[file]
	if !ok {
		return nil, []error{fmt.Errorf("missing prepared rule file %q", file)}
	}
	return groups, nil
}

// Parse gives the manager a fresh expression using the same parser as preflight.
func (r *geoRules) Parse(text string) (parser.Expr, error) {
	return r.parser.ParseExpr(text)
}

// New groups may reach their first tick before Update returns. Reused groups
// keep an older callback, so only capture the gate, never the candidate query.
func (r *geoRules) iteration(stopping, ready <-chan struct{}) rules.GroupEvalIterationFunc {
	return func(ctx context.Context, g *rules.Group, at time.Time) {
		// A tick that arrived during publication must already count as in
		// flight if another reload follows immediately after the gate opens.
		r.runningMu.Lock()
		r.running[g] = true
		r.runningMu.Unlock()
		defer func() {
			r.runningMu.Lock()
			delete(r.running, g)
			r.runningMu.Unlock()
		}()

		select {
		case <-stopping:
			return
		case <-ready:
		}
		r.publishMu.Lock()
		query := r.query
		r.publishMu.Unlock()

		// Parallel rules and annotation queries inherit the same configuration.
		rules.DefaultEvalIterationFunc(context.WithValue(ctx, geoRuleQueryKey{}, query), g, at)
	}
}

// Match retained rule identities like Group.CopyState. Stopping a changed
// group in the middle of a tick can otherwise skip its remaining rules.
func retainsRule(old *rules.Group, next rulefmt.RuleGroup) bool {
	ids := make(map[string]struct{}, len(next.Rules))
	for _, rule := range next.Rules {
		ids[rule.Record+rule.Alert+rules.FromMaps(next.Labels, rule.Labels).String()] = struct{}{}
	}
	for _, rule := range old.Rules() {
		if _, ok := ids[rule.Name()+rule.Labels().String()]; ok {
			return true
		}
	}
	return false
}

const ruleSwitchTimeout = 2 * time.Second

// Check the default scheduler's slots without taking over scheduling. A group
// with no completed iteration may still be waiting for its first scheduled tick.
func (r *geoRules) switchWindow(groups []*rules.Group) bool {
	r.runningMu.Lock()
	defer r.runningMu.Unlock()
	now := time.Now()
	for _, g := range groups {
		due := g.EvalTimestamp(now.UnixNano())
		last := g.GetLastEvalTimestamp()
		if last.IsZero() {
			last = r.applied[g].published
		}
		if r.running[g] || last.Before(due) {
			return false
		}
		// Leave room for the manager to compare and replace groups under normal load.
		margin := min(25*time.Millisecond, g.Interval()/8)
		if due.Add(g.Interval()).Sub(now) <= margin {
			return false
		}
	}
	return true
}

func (r *geoRules) waitForSwitch(ctx context.Context, next map[string]rulefmt.RuleGroup) error {
	var affected []*rules.Group
	for group, previous := range r.applied {
		key := rules.GroupKey(group.File(), group.Name())
		candidate, ok := next[key]
		if ok && !reflect.DeepEqual(previous.definition, candidate) && retainsRule(group, candidate) {
			affected = append(affected, group)
		}
	}
	if len(affected) == 0 {
		return ctx.Err()
	}

	timeout := time.NewTimer(ruleSwitchTimeout)
	defer timeout.Stop()
	tick := time.NewTicker(2 * time.Millisecond)
	defer tick.Stop()
	for !r.switchWindow(affected) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout.C:
			return errors.New("retry the reload after the partially changed rule groups finish an evaluation")
		case <-tick.C:
		}
	}
	return ctx.Err()
}

// update is serialized with Manager.Stop by the service. No publication lock
// may span Update: the manager waits for old iteration callbacks to complete.
func (r *geoRules) update(ctx context.Context, m *rules.Manager, cfg *config.Config, externalURL string, batch *ruleBatch, query rules.QueryFunc, publish func()) error {
	next := make(map[string]rulefmt.RuleGroup)
	for file, contents := range batch.contents {
		for _, group := range contents.Groups {
			if group.Interval == 0 {
				group.Interval = cfg.GlobalConfig.EvaluationInterval
			}
			next[rules.GroupKey(file, group.Name)] = group
		}
	}

	ready := make(chan struct{})
	iteration := r.iteration(ctx.Done(), ready)
	if err := r.waitForSwitch(ctx, next); err != nil {
		return err
	}
	r.loading = batch.contents
	err := m.Update(time.Duration(cfg.GlobalConfig.EvaluationInterval), batch.files, cfg.GlobalConfig.ExternalLabels, externalURL, iteration)
	r.loading = nil
	if err != nil {
		return err
	}

	groups := m.RuleGroups()
	applied := make(map[*rules.Group]appliedRuleGroup, len(groups))
	r.publishMu.Lock()
	defer r.publishMu.Unlock()
	publish()
	r.query = query
	// Only a new group gets a new first-slot baseline. A tick preceding
	// publication may belong to an older group with the same name.
	now := time.Now()
	for _, group := range groups {
		published := r.applied[group].published
		if published.IsZero() {
			published = now
		}
		applied[group] = appliedRuleGroup{
			definition: next[rules.GroupKey(group.File(), group.Name())],
			published:  published,
		}
	}
	r.applied = applied
	close(ready)
	return nil
}
