// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build geosqlite && cgo

package catalog

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func database(t *testing.T, sql string) Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "catalog.sqlite")
	cmd := exec.CommandContext(t.Context(), "python3", "-c", `import sqlite3,sys
with sqlite3.connect(sys.argv[1]) as db:
 if "GeomFromText" in sys.argv[2]:
  db.enable_load_extension(True)
  db.load_extension("mod_spatialite")
 db.executescript(sys.argv[2])
`, path, sql)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	return Config{File: path}
}

func TestReadOnlyCatalog(t *testing.T) {
	cfg := database(t, `create table devices(id text, "limit" real, enabled integer, note text);
 insert into devices values('a', 0, 1, ''),('b', 93.2, 0, NULL);
 create view device_view as select * from devices;`)
	src := Source{Key: "id", Table: "devices", Fields: map[string]string{"id": "string", "limit": "float64", "enabled": "int64", "note": "string"}, RequiredKeys: []string{"a", "b"}}
	cfg.Tables = map[string]Source{"fleet": src}
	before, err := os.ReadFile(cfg.File)
	require.NoError(t, err)
	s, err := Load("", cfg)
	require.NoError(t, err)
	rows, err := s.Lookup("fleet", false)
	require.NoError(t, err)
	require.Equal(t, map[string]any{"id": "a", "limit": float64(0), "enabled": int64(1), "note": ""}, rows.Rows[0].Fields)
	require.Nil(t, rows.Rows[1].Fields["note"])
	again, err := Load("", cfg)
	require.NoError(t, err)
	require.Equal(t, s.Version, again.Version)
	_, err = s.Lookup("fleet", true)
	require.ErrorContains(t, err, "undeclared")
	for _, name := range []string{"device_view", "unknown", `devices" union select 1`, "sqlite_schema"} {
		cfg.Tables["fleet"] = Source{Table: name, Key: "id", Fields: map[string]string{"id": "string"}}
		_, err = Load("", cfg)
		require.Error(t, err, name)
	}
	cfg.Tables["fleet"] = src
	cfg.MaxRows = 1
	_, err = Load("", cfg)
	require.ErrorContains(t, err, "max_rows")
	cfg.MaxRows = 0
	cfg.MaxBytes = 16
	_, err = Load("", cfg)
	require.ErrorContains(t, err, "max_bytes")
	cfg.MaxBytes = 0
	src.RequiredKeys = []string{"missing"}
	cfg.Tables["fleet"] = src
	_, err = Load("", cfg)
	require.ErrorContains(t, err, "missing required key")
	src.Fields["unknown"] = "string"
	_, err = Load("", cfg)
	require.ErrorContains(t, err, "no such column")
	after, err := os.ReadFile(cfg.File)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NotContains(t, rows.Fields, "unknown")
}

func TestSpatiaLiteCatalog(t *testing.T) {
	cfg := database(t, `create table areas(id, shape);
 insert into areas values('ok',GeomFromText('MULTIPOLYGON(((0 0,8 0,8 8,0 8,0 0),(1 1,1 2,2 2,2 1,1 1)),((10 0,12 0,12 1,10 1,10 0)))',4326));`)
	src := Source{Key: "id", Geometry: "shape", Type: "area", CRS: "OGC:CRS84", Fields: map[string]string{"id": "string"}}
	cfg.Layers = map[string]Source{"areas": src}
	s, err := Load("", cfg)
	require.NoError(t, err)
	d, err := s.Lookup("areas", true)
	require.NoError(t, err)
	require.Equal(t, "MultiPolygon", d.Rows[0].Geometry.Type)
	a, err := d.SelectAreas(nil)
	require.NoError(t, err)
	for point, want := range map[XY]bool{{0, 0}: true, {1.5, 1.5}: false, {2, 1.5}: true, {9, 0.5}: false, {11, 0.5}: true, {2, 8}: true, {3, 4}: true} {
		got, err := a.Contains(point, func(int) error { return nil })
		require.NoError(t, err)
		require.Equal(t, want, got, point)
	}
	src.CRS = "EPSG:4269"
	cfg.Layers["areas"] = src
	_, err = Load("", cfg)
	require.ErrorContains(t, err, "expected CRS")
}

func TestRejectInvalidReferenceRows(t *testing.T) {
	cfg := database(t, `
 CREATE TABLE duplicates(id, value); INSERT INTO duplicates VALUES ('A', 1),('A',2);
 CREATE TABLE blank(id,value); INSERT INTO blank VALUES ('',1);
 CREATE TABLE absent(id,value); INSERT INTO absent VALUES (NULL,0);
 CREATE TABLE wrong(id,value); INSERT INTO wrong VALUES ('Y','12');
 CREATE TABLE infinite(id,value); INSERT INTO infinite VALUES ('Z',1e500);
 CREATE TABLE badtext(id,value); INSERT INTO badtext VALUES (CAST(X'80' AS TEXT),1);
 CREATE TABLE with_blob(id,value); INSERT INTO with_blob VALUES ('Z',X'01');
 CREATE VIRTUAL TABLE boxes USING rtree(id,minX,maxX,minY,maxY);
 `)
	for table, want := range map[string]string{
		"duplicates": "duplicate business key", "blank": "empty business key", "absent": "empty business key",
		"wrong": "expected float64", "infinite": "expected float64", "badtext": "expected string", "with_blob": "expected float64",
		"boxes": "ordinary table", "boxes_node": "ordinary table",
	} {
		cfg.Tables = map[string]Source{table: {Key: "id", Fields: map[string]string{"id": "string", "value": "float64"}}}
		_, err := Load("", cfg)
		require.ErrorContains(t, err, want, table)
	}
}

func TestRejectInvalidSpatialRows(t *testing.T) {
	cfg := database(t, `
 CREATE TABLE crossed(id,geom);
 INSERT INTO crossed VALUES('s',GeomFromText('POLYGON((0 0,3 3,3 0,0 3,0 0))',4326));
 CREATE TABLE empty(id,geom); INSERT INTO empty VALUES('e',NULL);
 CREATE TABLE elevated(id,geom); INSERT INTO elevated VALUES('z',GeomFromText('POINT Z(1 2 3)',4326));
 CREATE TABLE wrong_family(id,geom); INSERT INTO wrong_family VALUES('l',GeomFromText('LINESTRING(1 2,2 3)',4326));
 `)
	for table, kind := range map[string]string{"crossed": "area", "empty": "area", "elevated": "point", "wrong_family": "point"} {
		cfg.Layers = map[string]Source{table: {Key: "id", Fields: map[string]string{"id": "string"}, Geometry: "geom", Type: kind, CRS: "OGC:CRS84"}}
		_, err := Load("", cfg)
		require.ErrorContains(t, err, table)
	}
}

func TestRejectCorruptOrInvalidDatabase(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "data.sqlite")
	cfg := Config{File: "data.sqlite", Tables: map[string]Source{"items": {Key: "id", Fields: map[string]string{"id": "int64"}}}}
	yaml := filepath.Join(dir, "geo.yml")
	_, err := Load(yaml, cfg)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.WriteFile(path, []byte("not a database"), 0o600))
	_, err = Load(yaml, cfg)
	require.ErrorContains(t, err, "SQLite")
	cfg.File = dir
	_, err = Load(yaml, cfg)
	require.ErrorContains(t, err, "regular file")
}
