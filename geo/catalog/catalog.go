// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

// Package catalog loads immutable snapshots of explicitly declared SQLite
// tables and SpatiaLite features for use by the Geo query evaluator.
package catalog

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/grafana/regexp"
)

// Config describes one database. Relative paths resolve next to the Geo YAML.
type Config struct {
	File     string            `yaml:"file"`
	MaxRows  int               `yaml:"max_rows,omitempty"`
	MaxBytes int               `yaml:"max_bytes,omitempty"`
	Tables   map[string]Source `yaml:"tables,omitempty"`
	Layers   map[string]Source `yaml:"layers,omitempty"`
}

// Source is an allowlist of readable columns in one ordinary SQLite table.
// The logical selector name defaults to the table name. A layer also declares
// the geometry column, family, CRS and optional per-metric coverage evidence.
type Source struct {
	Table        string            `yaml:"table,omitempty"`
	Key          string            `yaml:"key"`
	Fields       map[string]string `yaml:"fields"`
	RequiredKeys []string          `yaml:"required_keys,omitempty"`
	Geometry     string            `yaml:"geometry,omitempty"`
	Type         string            `yaml:"type,omitempty"`
	CRS          string            `yaml:"crs,omitempty"`
	Coverage     map[string]string `yaml:"coverage,omitempty"`
}

// Snapshot is immutable after Load. No database resources survive a load.
type Snapshot struct {
	Version        string
	tables, layers map[string]*Dataset
}

// Dataset is read-only, including its rows, fields and geometries.
type Dataset struct {
	Source
	Rows  []Row
	byKey map[string]int
	index *areaNode
}

// Row contains only declared fields. Nil fields represent SQL NULL.
type Row struct {
	Fields   map[string]any `json:"fields"`
	Geometry *Geometry      `json:"geometry,omitempty"`
	size     int
}

// Size returns a conservative byte charge for serializing this row.
func (r Row) Size() int { return r.size }

// Lookup finds one declared table or layer, even if it has no rows.
func (s *Snapshot) Lookup(name string, layer bool) (*Dataset, error) {
	if s == nil {
		return nil, errors.New("static data is not configured")
	}
	d := s.tables[name]
	kind := "table"
	if layer {
		d = s.layers[name]
		kind = "layer"
	}
	if d == nil {
		return nil, fmt.Errorf("undeclared static %s %q", kind, name)
	}
	return d, nil
}

// Index returns the position of a unique business key in Rows.
func (d *Dataset) Index(key string) (int, bool) {
	i, ok := d.byKey[key]
	return i, ok
}

// Text converts a non-null projected value to canonical matcher and label text.
func Text(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'g', -1, 64)
	default:
		return ""
	}
}

var identifier = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z_0-9]*$`)

func (s Source) validate(layer bool) error {
	if !identifier.MatchString(s.Table) || strings.HasPrefix(strings.ToLower(s.Table), "sqlite_") {
		return fmt.Errorf("invalid table %q", s.Table)
	}
	if len(s.Fields) == 0 || len(s.Fields) > 128 || (s.Fields[s.Key] != "string" && s.Fields[s.Key] != "int64") {
		return errors.New("declare 1 to 128 fields and a string or int64 key")
	}
	names := map[string]bool{}
	for name, typ := range s.Fields {
		folded := strings.ToLower(name)
		if !identifier.MatchString(name) || strings.HasPrefix(name, "__") || names[folded] {
			return fmt.Errorf("invalid or duplicate column %q", name)
		}
		names[folded] = true
		if typ != "string" && typ != "int64" && typ != "float64" {
			return fmt.Errorf("invalid type %q for %s", typ, name)
		}
	}
	if !layer {
		if s.Geometry != "" || s.CRS != "" || s.Type != "" || len(s.Coverage) > 0 {
			return errors.New("only layers may declare geometry, type, crs or coverage")
		}
		return nil
	}
	if !identifier.MatchString(s.Geometry) || names[strings.ToLower(s.Geometry)] {
		return errors.New("declare a separate geometry column")
	}
	if s.Type != "point" && s.Type != "line" && s.Type != "area" {
		return errors.New("layer type must be point, line or area")
	}
	if s.srid() == 0 {
		return fmt.Errorf("invalid CRS %q, expected EPSG:<positive SRID> or OGC:CRS84", s.CRS)
	}
	for m, v := range s.Coverage {
		if s.Type != "area" || m == "" || v == "" {
			return errors.New("coverage requires an area layer, metric and attribute or *")
		}
	}
	return nil
}

func (s Source) srid() int {
	if s.CRS == "OGC:CRS84" {
		return 4326
	}
	v, err := strconv.ParseInt(strings.TrimPrefix(s.CRS, "EPSG:"), 10, 32)
	if err != nil || v <= 0 || s.CRS != "EPSG:"+strconv.FormatInt(v, 10) {
		return 0
	}
	return int(v)
}

// Load validates every source in one read transaction. It returns a fully
// indexed generation or an error, without modifying the previous generation.
func Load(path string, cfg Config) (*Snapshot, error) {
	if cfg.MaxRows == 0 {
		cfg.MaxRows = 100000
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = 128 << 20
	}
	if cfg.MaxRows < 1 || cfg.MaxBytes < 1 {
		return nil, errors.New("static max_rows and max_bytes must be positive")
	}
	if cfg.File == "" || len(cfg.Tables)+len(cfg.Layers) == 0 {
		return nil, errors.New("static requires file and at least one table or layer")
	}
	if !filepath.IsAbs(cfg.File) {
		cfg.File = filepath.Join(filepath.Dir(path), cfg.File)
	}
	full, err := filepath.Abs(cfg.File)
	if err != nil {
		return nil, err
	}
	st, err := os.Stat(full)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, errors.New("static database must be a regular file")
	}
	l := loader{rows: cfg.MaxRows, bytes: cfg.MaxBytes, digest: sha256.New()}
	snap := &Snapshot{tables: map[string]*Dataset{}, layers: map[string]*Dataset{}}
	var datasets []*Dataset
	for i, sources := range []map[string]Source{cfg.Tables, cfg.Layers} {
		for _, name := range slices.Sorted(maps.Keys(sources)) {
			if !identifier.MatchString(name) {
				return nil, fmt.Errorf("invalid dataset name %q", name)
			}
			s := sources[name]
			if s.Table == "" {
				s.Table = name
			}
			if err := s.validate(i == 1); err != nil {
				return nil, fmt.Errorf("static %q: %w", name, err)
			}
			s.Fields = maps.Clone(s.Fields)
			s.Coverage = maps.Clone(s.Coverage)
			s.RequiredKeys = slices.Clone(s.RequiredKeys)
			d := &Dataset{Source: s, byKey: map[string]int{}}
			if i == 0 {
				snap.tables[name] = d
			} else {
				snap.layers[name] = d
			}
			datasets = append(datasets, d)
		}
	}
	// Hash the declarations as well as the data. The same physical table can
	// be exposed under several names and with different coverage contracts.
	enc := json.NewEncoder(l.digest)
	if err := enc.Encode(cfg.Tables); err != nil {
		return nil, err
	}
	if err := enc.Encode(cfg.Layers); err != nil {
		return nil, err
	}
	if err := l.read(full, datasets, len(cfg.Layers) > 0); err != nil {
		return nil, err
	}
	for _, d := range datasets {
		for _, key := range d.RequiredKeys {
			if _, ok := d.Index(key); !ok {
				return nil, fmt.Errorf("static table %q missing required key %s=%q", d.Table, d.Key, key)
			}
		}
		if d.Type == "area" && len(d.Rows) > 0 {
			ids := make([]int, len(d.Rows))
			for i := range ids {
				ids[i] = i
			}
			d.index = d.buildIndex(ids)
		}
	}
	snap.Version = hex.EncodeToString(l.digest.Sum(nil))
	return snap, nil
}

type loader struct {
	rows, bytes int
	digest      hash.Hash
}

// The packed median split indexes feature envelopes. Leaves hold indexes
// into the stable database row order, not copies of the underlying rings.
type areaNode struct {
	box         bounds
	left, right *areaNode
	ids         []int
}

func (d *Dataset) buildIndex(ids []int) *areaNode {
	node := &areaNode{box: emptyBounds()}
	for _, i := range ids {
		b := d.Rows[i].Geometry.box
		node.box.include(b.lo)
		node.box.include(b.hi)
	}
	if len(ids) <= 8 {
		node.ids = ids
		return node
	}
	axis := 0
	if node.box.hi[1]-node.box.lo[1] > node.box.hi[0]-node.box.lo[0] {
		axis = 1
	}
	slices.SortFunc(ids, func(a, b int) int {
		pa, pb := d.Rows[a].Geometry.box, d.Rows[b].Geometry.box
		return cmp.Compare(pa.lo[axis]+pa.hi[axis], pb.lo[axis]+pb.hi[axis])
	})
	mid := len(ids) / 2
	node.left = d.buildIndex(ids[:mid])
	node.right = d.buildIndex(ids[mid:])
	return node
}

// Areas is an immutable view of selected polygons. All positions (including
// Visit callbacks) are relative to the selection, never to the entire layer.
type Areas struct {
	Layer     *Dataset
	rows      []int
	positions map[int]int
	box       bounds
}

// SelectAreas borrows distinct row IDs in source order. Nil selects the whole
// layer. Reject an empty condition instead of silently reporting zero hits.
func (d *Dataset) SelectAreas(rows []int) (*Areas, error) {
	if d.Type != "area" || d.index == nil || rows != nil && len(rows) == 0 {
		return nil, errors.New("expected a nonempty area selection")
	}
	a := &Areas{Layer: d, rows: rows, box: d.index.box}
	if rows != nil {
		a.box = emptyBounds()
		a.positions = make(map[int]int, len(rows))
		for i, id := range rows {
			if id < 0 || id >= len(d.Rows) || i > 0 && id <= rows[i-1] {
				return nil, errors.New("invalid area row order")
			}
			a.positions[id] = i
			box := d.Rows[id].Geometry.box
			a.box.include(box.lo)
			a.box.include(box.hi)
		}
	}
	return a, nil
}

// Bounds returns the inclusive envelope of the selected features.
func (a *Areas) Bounds() (lo, hi XY) { return a.box.lo, a.box.hi }

// Len returns the number of selected features.
func (a *Areas) Len() int {
	if a.rows == nil {
		return len(a.Layer.Rows)
	}
	return len(a.rows)
}

// Row returns a selected feature in source order.
func (a *Areas) Row(pos int) Row {
	if a.rows != nil {
		pos = a.rows[pos]
	}
	return a.Layer.Rows[pos]
}

// Position maps a layer row to its position within this selection.
func (a *Areas) Position(row int) (int, bool) {
	if a.rows == nil {
		return row, row >= 0 && row < len(a.Layer.Rows)
	}
	i, ok := a.positions[row]
	return i, ok
}

// Visit calls hit once per covering feature, stopping when hit returns true.
// The return value reports an early stop. No per-point candidate list is built.
func (a *Areas) Visit(p XY, work Work, hit func(int) bool) (bool, error) {
	if a.Len() <= 8 {
		if err := work(a.Len()); err != nil {
			return false, err
		}
		for i := range a.Len() {
			ok, err := a.Row(i).Geometry.covers(p, work)
			if err != nil {
				return false, err
			}
			if ok && hit(i) {
				return true, nil
			}
		}
		return false, nil
	}
	return a.visit(a.Layer.index, p, work, hit)
}

func (a *Areas) visit(node *areaNode, p XY, work Work, hit func(int) bool) (bool, error) {
	if err := work(1 + len(node.ids)); err != nil {
		return false, err
	}
	if !node.box.contains(p) {
		return false, nil
	}
	if node.left != nil {
		if done, err := a.visit(node.left, p, work, hit); done || err != nil {
			return done, err
		}
		return a.visit(node.right, p, work, hit)
	}
	for _, i := range node.ids {
		pos, selected := a.Position(i)
		if !selected {
			continue
		}
		ok, err := a.Layer.Rows[i].Geometry.covers(p, work)
		if err != nil {
			return false, err
		}
		if ok && hit(pos) {
			return true, nil
		}
	}
	return false, nil
}

// Contains reports whether at least one of the selected areas covers p.
func (a *Areas) Contains(p XY, work Work) (bool, error) {
	return a.Visit(p, work, func(int) bool { return true })
}
