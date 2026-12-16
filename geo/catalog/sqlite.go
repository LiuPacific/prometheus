// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build geosqlite && cgo

package catalog

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"unicode/utf8"
)

// All SQL is generated from validated declarations during configuration
// loading. The connection is read-only and never escapes this function.
func (l *loader) read(path string, datasets []*Dataset, spatial bool) error {
	db, err := openSQLite(path, spatial)
	if err != nil {
		return err
	}
	defer db.close()
	tables, err := ordinaryTables(db, datasets)
	if err != nil {
		return err
	}
	for _, d := range datasets {
		if !tables[strings.ToLower(d.Table)] {
			return fmt.Errorf("static source %q must be an existing ordinary table", d.Table)
		}
		if err := l.loadTable(db, d); err != nil {
			return fmt.Errorf("static table %q: %w", d.Table, err)
		}
	}
	return nil
}

// Reject views and virtual or shadow tables even if a declaration refers to
// them by name. PRAGMA table_list is available since SQLite 3.37.
func ordinaryTables(db *connection, datasets []*Dataset) (map[string]bool, error) {
	out := map[string]bool{}
	for _, d := range datasets {
		out[strings.ToLower(d.Table)] = false
	}
	stmt, err := db.prepare("PRAGMA main.table_list")
	if err != nil {
		return nil, err
	}
	defer stmt.close()
	if stmt.columnCount() < 3 {
		return nil, errors.New("static data requires SQLite 3.37 or newer")
	}
	for {
		more, err := stmt.next()
		if !more {
			return out, err
		}
		name := strings.ToLower(stmt.text(1))
		if _, ok := out[name]; ok && stmt.text(2) == "table" {
			out[name] = true
		}
	}
}

func (l *loader) loadTable(db *connection, d *Dataset) error {
	fields := slices.Sorted(maps.Keys(d.Fields))
	columns := make([]string, 0, len(fields)+3)
	for _, name := range fields {
		columns = append(columns, `"`+name+`"`)
	}
	if d.Geometry != "" {
		col := `"` + d.Geometry + `"`
		columns = append(columns, "ST_Srid("+col+")", "ST_IsValid("+col+")", "ST_AsBinary("+col+")")
	}
	stmt, err := db.prepare(`SELECT ` + strings.Join(columns, ",") + ` FROM main."` + d.Table + `"`)
	if err != nil {
		return err
	}
	defer stmt.close()
	l.digest.Write([]byte{0})
	enc := json.NewEncoder(l.digest)
	for {
		more, err := stmt.next()
		if !more {
			return err
		}
		if l.rows <= 0 {
			return errors.New("static data exceeds max_rows")
		}
		l.rows--
		if err := l.charge(512 + len(fields)*160); err != nil {
			return err
		}
		row := Row{Fields: make(map[string]any, len(fields)), size: 128}
		for i, name := range fields {
			value, err := l.value(stmt, i, d.Fields[name])
			if err != nil {
				return fmt.Errorf("row %d field %q: %w", len(d.Rows)+1, name, err)
			}
			row.Fields[name] = value
			row.size += len(name) + 32
			if text, ok := value.(string); ok {
				row.size += 6 * len(text)
			}
		}
		key := Text(row.Fields[d.Key])
		if key == "" {
			return fmt.Errorf("missing or empty business key %s", d.Key)
		}
		if _, ok := d.Index(key); ok {
			return fmt.Errorf("duplicate business key %s=%q", d.Key, key)
		}
		if err := enc.Encode(row.Fields); err != nil {
			return err
		}
		if d.Geometry != "" {
			i := len(fields)
			if stmt.integer(i) != int64(d.srid()) {
				return fmt.Errorf("key %q: expected CRS %s", key, d.CRS)
			}
			if stmt.integer(i+1) != 1 || stmt.kind(i+2) != sqliteBlob {
				return fmt.Errorf("key %q: invalid geometry", key)
			}
			n := stmt.size(i + 2)
			// Include the WKB copy, vertices, ring indexes and JSON shape wrappers.
			if err := l.charge(8 * n); err != nil {
				return err
			}
			raw := stmt.blob(i + 2)
			row.Geometry, err = decodeGeometry(raw, d.Type)
			if err != nil {
				return fmt.Errorf("key %q: %w", key, err)
			}
			row.size += 4*len(raw) + 128
			l.digest.Write(binary.LittleEndian.AppendUint32(nil, uint32(n)))
			l.digest.Write(raw)
		}
		d.byKey[key] = len(d.Rows)
		d.Rows = append(d.Rows, row)
	}
}

func (l *loader) value(s *statement, i int, kind string) (any, error) {
	typ := s.kind(i)
	if typ == sqliteNull {
		return nil, nil
	}
	switch kind {
	case "string":
		if typ == sqliteText {
			if err := l.charge(s.size(i)); err != nil {
				return nil, err
			}
			v := s.text(i)
			if utf8.ValidString(v) {
				return v, nil
			}
		}
	case "int64":
		if typ == sqliteInteger {
			return s.integer(i), nil
		}
	case "float64":
		if typ == sqliteFloat || typ == sqliteInteger {
			v := s.number(i)
			if !math.IsInf(v, 0) && !math.IsNaN(v) {
				return v, nil
			}
		}
	}
	return nil, fmt.Errorf("expected %s or NULL", kind)
}

func (l *loader) charge(n int) error {
	if n < 0 || l.bytes < n {
		return errors.New("static data exceeds max_bytes")
	}
	l.bytes -= n
	return nil
}
