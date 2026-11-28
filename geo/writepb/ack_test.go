// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package writepb_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/geo/writepb"
)

func TestCheckAcknowledgement(t *testing.T) {
	// A standard receiver may accept a payload as an empty write and respond
	// with 204. Only a correctly counted Geo header confirms delivery.
	for _, tc := range []struct {
		name   string
		status int
		values []string
		ok     bool
	}{
		{"confirmed", 204, []string{"2"}, true},
		{"wrong endpoint", 204, nil, false},
		{"undercount", 204, []string{"1"}, false},
		{"overcount", 204, []string{"3"}, false},
		{"bad count", 204, []string{"2.0"}, false},
		{"duplicate header", 204, []string{"2", "1"}, false},
		{"wrong status", 200, []string{"2"}, false},
		{"busy", 429, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for _, v := range tc.values {
					w.Header().Add(writepb.AcknowledgedHeader, v)
				}
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(server.Close)
			resp, err := server.Client().Post(server.URL, "application/x-protobuf", http.NoBody)
			require.NoError(t, err)
			defer resp.Body.Close()
			if tc.ok {
				require.NoError(t, writepb.CheckAcknowledgement(resp, 2))
			} else {
				require.Error(t, writepb.CheckAcknowledgement(resp, 2))
			}
		})
	}
}
