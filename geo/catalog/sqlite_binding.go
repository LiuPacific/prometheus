// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build geosqlite && cgo

//nolint:gocritic // cgo adds unsafe imports and pointer checks flagged as dupImport and dupSubExpr.
package catalog

/*
#cgo LDFLAGS: -lsqlite3
#include <sqlite3.h>
#include <stdlib.h>

// Do not enable SQL's load_extension(), even while loading SpatiaLite.
// This is a fixed module name resolved by the host's dynamic linker.
static int geo_setup(sqlite3 *db, int spatial, char **err) {
 int rc = sqlite3_db_config(db, SQLITE_DBCONFIG_TRUSTED_SCHEMA, 0, NULL);
 if (rc == SQLITE_OK) rc = sqlite3_db_config(db, SQLITE_DBCONFIG_DEFENSIVE, 1, NULL);
 if (rc == SQLITE_OK) rc = sqlite3_db_config(db, SQLITE_DBCONFIG_DQS_DML, 0, NULL);
 if (rc == SQLITE_OK && spatial) {
   rc = sqlite3_db_config(db, SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION, 1, NULL);
   if (rc == SQLITE_OK) rc = sqlite3_load_extension(db, "mod_spatialite", NULL, err);
   if (rc == SQLITE_OK) rc = sqlite3_db_config(db, SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION, 0, NULL);
 }
 if (rc == SQLITE_OK) rc = sqlite3_exec(db, "PRAGMA query_only=ON; BEGIN", NULL, NULL, err);
 return rc;
}
*/
import "C"

import (
	"errors"
	"fmt"
	"unsafe"
)

const (
	maxCellBytes  = 16 << 20
	sqliteInteger = C.SQLITE_INTEGER
	sqliteFloat   = C.SQLITE_FLOAT
	sqliteNull    = C.SQLITE_NULL
	sqliteText    = C.SQLITE_TEXT
	sqliteBlob    = C.SQLITE_BLOB
)

type (
	connection struct{ db *C.sqlite3 }
	statement  struct{ stmt *C.sqlite3_stmt }
)

func openSQLite(path string, spatial bool) (_ *connection, retErr error) {
	file := C.CString(path)
	defer C.free(unsafe.Pointer(file))
	var db *C.sqlite3
	rc := C.sqlite3_open_v2(file, &db, C.SQLITE_OPEN_READONLY, nil)
	if db == nil {
		return nil, errors.New("cannot allocate SQLite connection")
	}
	defer func() {
		if retErr != nil {
			C.sqlite3_close(db)
		}
	}()
	if rc != C.SQLITE_OK || C.sqlite3_db_readonly(db, nil) != 1 {
		return nil, dbError(db)
	}
	var msg *C.char
	var module C.int
	if spatial {
		module = 1
	}
	if C.geo_setup(db, module, &msg) != C.SQLITE_OK {
		if msg != nil {
			defer C.sqlite3_free(unsafe.Pointer(msg))
			return nil, fmt.Errorf("initializing SQLite (SpatiaLite=%t): %s", spatial, C.GoString(msg))
		}
		return nil, dbError(db)
	}
	C.sqlite3_limit(db, C.SQLITE_LIMIT_LENGTH, maxCellBytes)

	return &connection{db: db}, nil
}

func (c *connection) close() { C.sqlite3_close(c.db) }

func dbError(db *C.sqlite3) error { return fmt.Errorf("SQLite: %s", C.GoString(C.sqlite3_errmsg(db))) }

func (c *connection) prepare(query string) (*statement, error) {
	db := c.db
	sql := C.CString(query)
	defer C.free(unsafe.Pointer(sql))
	var stmt *C.sqlite3_stmt
	if C.sqlite3_prepare_v3(db, sql, -1, C.SQLITE_PREPARE_NO_VTAB, &stmt, nil) != C.SQLITE_OK {
		return nil, dbError(db)
	}
	if C.sqlite3_stmt_readonly(stmt) == 0 {
		C.sqlite3_finalize(stmt)
		return nil, errors.New("expected read-only statement")
	}
	return &statement{stmt: stmt}, nil
}

func (s *statement) close() { C.sqlite3_finalize(s.stmt) }
func (s *statement) next() (bool, error) {
	switch C.sqlite3_step(s.stmt) {
	case C.SQLITE_DONE:
		return false, nil
	case C.SQLITE_ROW:
		return true, nil
	default:
		return false, dbError(C.sqlite3_db_handle(s.stmt))
	}
}

func (s *statement) columnCount() int     { return int(C.sqlite3_column_count(s.stmt)) }
func (s *statement) kind(i int) int       { return int(C.sqlite3_column_type(s.stmt, C.int(i))) }
func (s *statement) size(i int) int       { return int(C.sqlite3_column_bytes(s.stmt, C.int(i))) }
func (s *statement) integer(i int) int64  { return int64(C.sqlite3_column_int64(s.stmt, C.int(i))) }
func (s *statement) number(i int) float64 { return float64(C.sqlite3_column_double(s.stmt, C.int(i))) }
func (s *statement) text(i int) string {
	p := C.sqlite3_column_text(s.stmt, C.int(i))
	return C.GoStringN((*C.char)(unsafe.Pointer(p)), C.int(s.size(i)))
}

func (s *statement) blob(i int) []byte {
	p := C.sqlite3_column_blob(s.stmt, C.int(i))
	return C.GoBytes(p, C.int(s.size(i)))
}
