// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// The client only counts completed operations. Never replay an ambiguous write.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

var client = http.Client{
	Transport:     &http.Transport{MaxIdleConnsPerHost: 128, MaxIdleConns: 384, DisableCompression: true},
	Timeout:       30 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

type workload struct {
	ips                                     []string
	kind                                    string
	rotation, seconds, clients, width, jobs int
}

type answer struct {
	Op, Node, Created, State string
	Result                   json.RawMessage
	Queued                   int
	Output                   *struct{ Value string }
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func (w workload) call(node int, path, op string, width int, data []string) (answer, time.Duration) {
	method := "GET"
	var body io.Reader
	if data != nil {
		raw, err := json.Marshal(data)
		must(err)
		body = bytes.NewReader(raw)
		method = "POST"
	}
	req, err := http.NewRequest(method, "http://"+w.ips[node]+":8080/"+path, body)
	must(err)
	req.Header.Set("x-operation", op)
	req.Header.Set("x-count", strconv.Itoa(width))
	req.Header.Set("Content-Type", "application/json")
	start := time.Now()
	res, err := client.Do(req)
	must(err)
	raw, err := io.ReadAll(res.Body)
	elapsed := time.Since(start)
	res.Body.Close()
	must(err)
	if res.StatusCode != 200 {
		panic(fmt.Sprintf("%s %s: %d %.240s", method, path, res.StatusCode, raw))
	}
	var response answer
	must(json.Unmarshal(raw, &response))
	return response, elapsed
}

func values(key, version, width int) []string {
	out := make([]string, width)
	for i := range out {
		var text [256]byte
		for j := 0; j < 4; j++ {
			digest := sha256.Sum256([]byte(fmt.Sprintf("%d/%d/%d/%d", key, version, i, j)))
			hex.Encode(text[64*j:], digest[:])
		}
		out[i] = string(text[:])
	}
	return out
}

func (w workload) owner(k int) int { return (k + w.rotation) % 3 }

func (w workload) record(k, version int, init, read, forward bool) time.Duration {
	var data []string
	expected := values(k, version, w.width)
	if !read {
		data = expected
	}
	node := w.owner(k)
	if forward {
		node = (node + 1) % 3
	}
	op := w.kind
	if init && op == "sql" {
		op = "sql-init"
	}
	res, d := w.call(node, fmt.Sprintf("cells/r%d", k), op, w.width, data)
	if res.Op != op || res.Node != fmt.Sprintf("n%d", w.owner(k)+1) {
		panic("primitive or owner mismatch")
	}
	if read {
		var rows []string
		must(json.Unmarshal(res.Result, &rows))
		if !slices.Equal(rows, expected) {
			panic("read returned stale or missing data")
		}
	} else if string(res.Result) != strconv.Itoa(w.width) {
		panic("write count mismatch")
	}
	return d
}

func parallel(clients int, run func(int)) {
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(id int) { defer wg.Done(); run(id) }(i)
	}
	wg.Wait()
}

func emit(v any) { must(json.NewEncoder(os.Stdout).Encode(v)) }

func percentiles(latencies []time.Duration) map[string]float64 {
	slices.Sort(latencies)
	n := len(latencies)
	if n == 0 {
		panic("empty phase")
	}
	percentile := func(q float64) float64 { return float64(latencies[int(math.Ceil(q*float64(n)))-1]) / 1e6 }
	return map[string]float64{"p50_ms": percentile(.5), "p95_ms": percentile(.95), "p99_ms": percentile(.99), "max_ms": percentile(1)}
}

func metrics(phase string, clients, width int, warm bool, elapsed time.Duration, latencies []time.Duration) {
	n := len(latencies)
	row := map[string]any{"phase": phase, "warm": warm, "clients": clients, "seconds": elapsed.Seconds(),
		"requests": n, "width": width, "rps": float64(n) / elapsed.Seconds(), "ops": float64(n*width) / elapsed.Seconds()}
	for k, v := range percentiles(latencies) {
		row[k] = v
	}
	emit(row)
}

// The runner samples both engines between phases. A read can itself wait
// for a checkpoint write, so count write proofs before issuing any reads.
func (w workload) storage(phase string, cells int) {
	if (cells != 96 && cells != 192 && cells != 384) || w.clients < 1 || cells%w.clients != 0 {
		panic("invalid cell count or overlapping client strides")
	}
	versions := make([]int, cells)
	verify := func() {
		parallel(6, func(id int) {
			for k := id; k < cells; k += 6 {
				w.record(k, versions[k], false, true, true)
			}
		})
	}
	read := phase == "read"
	switch phase {
	case "write":
		parallel(6, func(id int) {
			for k := id; k < cells; k += 6 {
				w.record(k, 0, true, false, false)
				w.record(k, 0, false, true, true)
			}
		})
	case "read":
		var supplied []int
		must(json.NewDecoder(os.Stdin).Decode(&supplied))
		if len(supplied) != cells || slices.Min(supplied) < 0 {
			panic("invalid version handoff")
		}
		versions = supplied
		verify()
	default:
		panic("invalid storage phase")
	}
	for _, warm := range []bool{true, false} {
		seconds := w.seconds
		if warm {
			seconds = 1
		}
		samples := make([][]time.Duration, w.clients)
		start := time.Now()
		end := start.Add(time.Duration(seconds) * time.Second)
		parallel(w.clients, func(id int) {
			// Disjoint strides keep exactly one writer per entity.
			for k := id; time.Now().Before(end); k = (k + w.clients) % cells {
				if !read {
					versions[k]++
				}
				d := w.record(k, versions[k], false, read, false)
				samples[id] = append(samples[id], d)
			}
		})
		elapsed := time.Since(start)
		metrics(phase, w.clients, w.width, warm, elapsed, slices.Concat(samples...))
	}
	if !read {
		emit(versions)
		return
	}
	verify()
	emit(map[string]any{"primitive": w.kind, "verified": cells, "versions": versions})
}

func messages(i int) []string {
	group := values(i, 1, 8)
	for j, s := range group {
		group[j] = fmt.Sprintf("m%d:%s", 8*i+j, s)
	}
	return group
}

func (w workload) delivered(i int) bool {
	expected := messages(i)
	keys := make([]string, len(expected))
	for j, s := range expected {
		keys[j], _, _ = strings.Cut(s, ":")
	}
	res, _ := w.call((w.owner(i)+1)%3, "cells/receipts", "receipts", 1, keys)
	if res.Op != "receipts" {
		panic("wrong receipt response")
	}
	var rows []*string
	must(json.Unmarshal(res.Result, &rows))
	if len(rows) != len(keys) {
		panic("receipt length mismatch")
	}
	all := true
	for j, s := range rows {
		if s == nil {
			all = false
		} else if *s != expected[j] {
			panic("wrong delivery")
		}
	}
	return all
}

func (w workload) complete(i int) bool {
	res, _ := w.call((w.owner(i)+1)%3, fmt.Sprintf("workflow/w%d", i), "", 1, nil)
	switch res.State {
	case "complete":
		if res.Output == nil || res.Output.Value != values(i, 1, 1)[0] {
			panic("incorrect workflow output")
		}
		return true
	case "queued", "running", "waiting", "waitingForPause", "pending":
		return false
	default:
		panic("unexpected workflow state: " + res.State)
	}
}

func (w workload) jobsRun() {
	// Activate all three owner logs before the producer window. One queue
	// can live on a single owner. Seed six cells on each node so that even
	// the other two owners have observable follower data beyond setup.
	control := w
	control.kind = "kv"
	control.width = 1
	for i := 0; i < 18; i++ {
		control.record(i, 0, true, false, false)
		control.record(i, 0, false, true, true)
	}
	width, phase := 1, "create"
	check := w.complete
	if w.kind == "queue" {
		width, phase, check = 8, "enqueue", w.delivered
	}
	samples := make([]time.Duration, w.jobs)
	issued := make([]time.Time, w.jobs)
	verified := make([]time.Duration, w.jobs)
	start := time.Now()
	parallel(w.clients, func(id int) {
		for i := id; i < w.jobs; i += w.clients {
			issued[i] = time.Now()
			if w.kind == "queue" {
				res, d := w.call(w.owner(i), "queue", "", 1, messages(i))
				if res.Queued != 8 {
					panic("enqueue refused")
				}
				samples[i] = d
			} else {
				key := fmt.Sprintf("w%d", i)
				res, d := w.call(w.owner(i), "workflow/"+key, "", 1, values(i, 1, 1))
				if res.Created != key {
					panic("workflow id mismatch")
				}
				samples[i] = d
			}
		}
	})
	metrics(phase, w.clients, width, false, time.Since(start), samples)
	deadline := time.Now().Add(120 * time.Second)
	parallel(min(6, w.clients), func(id int) {
		for i := id; i < w.jobs; i += min(6, w.clients) {
			for !check(i) {
				if time.Now().After(deadline) {
					panic("missing delivery or workflow output")
				}
				time.Sleep(150 * time.Millisecond)
			}
			// One observation per creation or batch, including the delay
			// until the client checks it after all producers have returned.
			verified[i] = time.Since(issued[i])
		}
	})
	emit(map[string]any{"primitive": w.kind, "verified": w.jobs * width, "through_verification_s": time.Since(start).Seconds(),
		"verification": percentiles(verified)})
}

func main() {
	if (len(os.Args) != 11 && len(os.Args) != 13) || os.Args[3] != "services" {
		panic("expected seconds rotation services family ip1 ip2 ip3 clients width jobs [cells write|read]")
	}
	number := func(i int) int { n, err := strconv.Atoi(os.Args[i]); must(err); return n }
	w := workload{os.Args[5:8], os.Args[4], number(2), number(1), number(8), number(9), number(10)}
	if w.seconds < 1 || w.seconds > 300 || w.rotation < 0 || w.rotation > 2 || w.clients < 1 || w.width < 1 || w.width > 64 || w.jobs < 1 || w.jobs > 1024 {
		panic("invalid limits")
	}
	for _, ip := range w.ips {
		if net.ParseIP(ip).To4() == nil {
			panic("invalid IPv4 address")
		}
	}
	switch w.kind {
	case "sql", "kv", "fs":
		if len(os.Args) != 13 {
			panic("expected cell count and phase")
		}
		w.storage(os.Args[12], number(11))
	case "queue", "workflow":
		if len(os.Args) != 11 || w.clients > 96 || w.jobs < w.clients || w.width != 1 {
			panic("invalid producer limits")
		}
		w.jobsRun()
	default:
		panic("unexpected service")
	}
}
