// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
package main

import (
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestStorageRejectsOverlappingClientsBeforeIO(t *testing.T) {
	for _, c := range []struct{ cells, clients int }{{192, 191}, {384, 385}, {192, 0}, {0, 1}} {
		func() {
			defer func() {
				if got := recover(); got != "invalid cell count or overlapping client strides" {
					t.Fatalf("invalid partition %+v produced %v", c, got)
				}
			}()
			workload{clients: c.clients}.storage("invalid", c.cells)
		}()
	}
}

func TestVerificationLatencyUsesNearestRankPerBatch(t *testing.T) {
	samples := make([]time.Duration, 100)
	for i := range samples {
		samples[i] = time.Duration(100-i) * time.Millisecond
	}
	got := percentiles(samples)
	if got["p50_ms"] != 50 || got["p95_ms"] != 95 || got["p99_ms"] != 99 || got["max_ms"] != 100 {
		t.Fatalf("incorrect latency percentiles %v", got)
	}
}

type reply string

func (r reply) RoundTrip(_ *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(r)))}, nil
}

func TestReceiptValidation(t *testing.T) {
	saved := client.Transport
	defer func() { client.Transport = saved }()
	w := workload{ips: []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}}
	rows := messages(1)
	if len(rows) != 8 || slices.Equal(rows, messages(0)) {
		t.Fatal("batch identities reused")
	}
	for _, test := range []struct {
		first  any
		want   bool
		reject bool
	}{
		{rows[0], true, false}, {nil, false, false}, {messages(0)[0], false, true},
	} {
		func() {
			defer func() {
				if got := recover(); (got != nil) != test.reject {
					t.Fatalf("unexpected outcome: %v", got)
				}
			}()
			entries := []any{test.first}
			for _, s := range rows[1:] {
				entries = append(entries, s)
			}
			body, err := json.Marshal(map[string]any{"op": "receipts", "result": entries})
			if err != nil {
				t.Fatal(err)
			}
			client.Transport = reply(body)
			if w.delivered(1) != test.want {
				t.Fatal("invalid completion result")
			}
		}()
	}
}

func TestValuesDifferAcrossKeysVersionsAndSlots(t *testing.T) {
	seen := make(map[string]bool)
	for key := 0; key < 3; key++ {
		for version := 0; version < 2; version++ {
			for _, s := range values(key, version, 64) {
				if seen[s] || len(s) != 256 {
					t.Fatal("value collision or wrong length")
				}
				seen[s] = true
			}
		}
	}
}
