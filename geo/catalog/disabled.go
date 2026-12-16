// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !geosqlite || !cgo

package catalog

import "errors"

func (*loader) read(string, []*Dataset, bool) error {
	return errors.New("static data requires CGO_ENABLED=1 and the geosqlite build tag")
}
