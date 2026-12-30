// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Closed-loop client for fleets that run side by side on the same guests. It
// loads one fleet at a time, in short slices and in a random order, so a busy
// host disturbs every fleet alike. It never replays a write. It stops at any
// failed or wrong answer, and it reads the acknowledged state back at the end.
//
//	duel agent ADDRESS   report the CPU, disk and network use of one server
//	duel < plan.json     run a plan and print one JSON object for each slice
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	cells    = 96 // cells of each application class
	services = 24 // KV namespaces and shared databases
	queues   = 6
	accounts = 20
	slots    = 200 // keys that one client rewrites in one cell or service
	chain    = 20  // alarms that one request sets off
)

type Case struct {
	Name    string `json:"name"`
	Clients int    `json:"clients"`
	// Enter through the owner, or through each server in turn.
	Direct bool `json:"direct"`
}

type Plan struct {
	Seed   int `json:"seed"`
	Blocks int `json:"blocks"`
	Warm   int `json:"warm_ms"`
	Slice  int `json:"slice_ms"`
	Gap    int `json:"gap_ms"`
	// Counter cells that stay open, with no traffic but that of the wide cases.
	Idle int `json:"idle"`
	// Rows of 32 KiB that each KV namespace, shared database and cell with values
	// of its own holds before the run.
	Fill   int    `json:"fill"`
	Cases  []Case `json:"cases"`
	Fleets []struct {
		Name string   `json:"name"`
		IPs  []string `json:"ips"`
		Port int      `json:"port"`
		PIDs []int    `json:"pids"`
	} `json:"fleets"`
}

// Whether a case begins with one of these names.
func (plan Plan) uses(names ...string) bool {
	for _, test := range plan.Cases {
		for _, name := range names {
			if strings.HasPrefix(test.Name, name) {
				return true
			}
		}
	}
	return false
}

type fleet struct {
	name    string
	servers []string
	seed    int
	idle    int
	client  *http.Client

	mu       sync.Mutex
	counts   map[string]int      // acknowledged writes by counter cell
	values   map[string]string   // last acknowledged value by path
	paths    map[string][]string // written paths by kind, for the read cases
	totals   map[string][2]int   // orders and their amount by account
	orders   map[string]string   // one order of each account
	messages map[int]int         // messages sent to each queue
	firings  map[string]int      // alarms that each cell fired
}

func newFleet(name string, ips []string, port, seed int) *fleet {
	var servers []string
	for _, ip := range ips {
		servers = append(servers, fmt.Sprintf("http://%s:%d", ip, port))
	}
	return &fleet{
		name: name, servers: servers, seed: seed,
		client: &http.Client{
			Transport:     &http.Transport{MaxIdleConnsPerHost: 128, MaxIdleConns: 400, DisableCompression: true},
			Timeout:       15 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		counts: map[string]int{}, values: map[string]string{}, paths: map[string][]string{},
		totals: map[string][2]int{}, orders: map[string]string{}, messages: map[int]int{},
		firings: map[string]int{},
	}
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

// A deterministic 256-byte text value.
func payload(tag string) string { return text(tag, 256) }

func text(tag string, length int) string {
	source := rand.New(rand.NewSource(int64(hash(tag))))
	out := make([]byte, length)
	copy(out, tag+".")
	for i := len(tag) + 1; i < len(out); i++ {
		out[i] = "abcdefghijklmnopqrstuvwxyz012345"[source.Intn(32)]
	}
	return string(out)
}

func hash(text string) uint32 {
	value := uint32(2166136261)
	for i := 0; i < len(text); i++ {
		value = (value ^ uint32(text[i])) * 16777619
	}
	return value
}

func (f *fleet) owner(index int) int { return (index + f.seed) % 3 }

// Spread the clients over a population. Two clients can choose the same cell.
func pick(worker, step, population int) int {
	return int(hash(fmt.Sprintf("%d/%d", worker, step))>>4) % population
}

// One request. `via` selects the entry server. A write carries a body.
func (f *fleet) call(via int, path string, body *string, out any) {
	method, reader := "GET", io.Reader(nil)
	if body != nil {
		method, reader = "POST", strings.NewReader(*body)
	}
	request, err := http.NewRequest(method, f.servers[via]+path, reader)
	check(err)
	response, err := f.client.Do(request)
	if err != nil {
		panic(f.name + ": " + err.Error())
	}
	data, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		panic(f.name + ": " + err.Error())
	}
	if response.StatusCode != 200 {
		panic(fmt.Sprintf("%s: %s %s via n%d returned %d: %.300s", f.name, method, path, via+1, response.StatusCode, data))
	}
	if err := json.Unmarshal(data, out); err != nil {
		panic(fmt.Sprintf("%s: %s %s: %v: %.300s", f.name, method, path, err, data))
	}
}

func (f *fleet) want(ok bool, path string, got any) {
	if !ok {
		panic(fmt.Sprintf("%s: wrong answer from %s: %+v", f.name, path, got))
	}
}

type answer struct {
	OK      bool    `json:"ok"`
	Value   *string `json:"value"`
	Changes int     `json:"changes"`
	Orders  int     `json:"orders"`
	Total   int     `json:"total"`
	Amount  int     `json:"amount"`
	Writes  int     `json:"writes"`
	Fired   int     `json:"fired"`
	Left    int     `json:"left"`
	Seen    int     `json:"seen"`
	Status  string  `json:"status"`
	Output  struct {
		Value     string `json:"value"`
		Confirmed bool   `json:"confirmed"`
	} `json:"output"`
}

// One operation of a case. Returns how many units of work it completed.
type operation func(worker, step int, via func(owner int) int) int

func (f *fleet) keep(kind, path, value string) {
	f.mu.Lock()
	if _, known := f.values[path]; !known {
		f.paths[kind] = append(f.paths[kind], path)
	}
	f.values[path] = value
	f.mu.Unlock()
}

// Write and read text values by key: `kind` names the write case, and the
// path of a value is /FAMILY/PREFIXn/KEY.
func (f *fleet) put(kind, family, prefix string, population, block int) operation {
	return func(worker, step int, via func(int) int) int {
		index := pick(worker, step%slots, population)
		path := fmt.Sprintf("/%s/%s%d/w%d-%d", family, prefix, index, worker, step%slots)
		value := payload(fmt.Sprintf("%s-%d-%d-%d", kind, block, worker, step))
		var got answer
		f.call(via(f.owner(index)), path, &value, &got)
		f.want(got.OK || got.Changes == 1, path, got)
		f.keep(kind, path, value)
		return 1
	}
}

func (f *fleet) get(kind string) operation {
	f.mu.Lock()
	paths := f.paths[kind]
	f.mu.Unlock()
	if len(paths) == 0 {
		panic("read case before its write case: " + kind)
	}
	return func(worker, step int, via func(int) int) int {
		path := paths[(worker*7919+step*104729)%len(paths)]
		var got answer
		f.call(via(f.owner(index(path))), path, nil, &got)
		f.mu.Lock()
		want := f.values[path]
		f.mu.Unlock()
		f.want(got.Value != nil && *got.Value == want, path, got)
		return 1
	}
}

// The number that ends the second part of a path.
func index(path string) int {
	name := strings.Split(path, "/")[2]
	at := len(name)
	for at > 0 && name[at-1] >= '0' && name[at-1] <= '9' {
		at--
	}
	value, err := strconv.Atoi(name[at:])
	check(err)
	return value
}

func (f *fleet) post(kind, family, prefix string, population, block int) operation {
	return func(worker, step int, via func(int) int) int {
		return f.order(kind, family, prefix, pick(worker, step, population), worker, step, via, block)
	}
}

func (f *fleet) order(kind, family, prefix string, at, worker, step int, via func(int) int, block int) int {
	account, amount := fmt.Sprintf("a%d", (worker+step)%accounts), 1+(worker*31+step)%97
	path := fmt.Sprintf("/%s/%s%d/b%d-%d-%d", family, prefix, at, block+1, worker, step)
	body := fmt.Sprintf(`{"account":%q,"amount":%d,"note":%q}`, account, amount, payload(path)[:120])
	var got answer
	f.call(via(f.owner(at)), path, &body, &got)
	key := fmt.Sprintf("/%s/%s%d %s", family, prefix, at, account)
	f.mu.Lock()
	total := f.totals[key]
	f.totals[key] = [2]int{total[0] + 1, total[1] + amount}
	f.orders[key] = path
	f.paths[kind] = append(f.paths[kind], path)
	f.mu.Unlock()
	// Another client can have a later answer already: the audit is exact.
	f.want(got.Orders > 0 && got.Total >= amount, path, got)
	return 1
}

func (f *fleet) find(kind string) operation {
	f.mu.Lock()
	paths := f.paths[kind]
	f.mu.Unlock()
	if len(paths) == 0 {
		panic("read case before its write case: " + kind)
	}
	return func(worker, step int, via func(int) int) int {
		path := paths[(worker*7919+step*104729)%len(paths)]
		var got answer
		f.call(via(f.owner(index(path))), path, nil, &got)
		parts := strings.Split(path[strings.LastIndex(path, "/")+2:], "-")
		id, _ := strconv.Atoi(parts[1])
		number, _ := strconv.Atoi(parts[2])
		f.want(got.Amount == 1+(id*31+number)%97 && got.Orders > 0, path, got)
		return 1
	}
}

func (f *fleet) operation(test Case, block int) operation {
	name := strings.TrimSuffix(test.Name, "-1")
	switch name {
	case "counter", "hot":
		return func(worker, step int, via func(int) int) int {
			at := pick(worker, step, cells)
			if name == "hot" {
				at = cells
			}
			path := fmt.Sprintf("/entities/entity-%d", at)
			body := payload(fmt.Sprintf("%s-%d-%d-%d", test.Name, block, worker, step))
			var got answer
			f.call(via(f.owner(at)), path, &body, &got)
			f.mu.Lock()
			f.counts[path]++
			f.mu.Unlock()
			f.want(got.Writes > 0, path, got)
			return 1
		}
	case "wide", "wide-get":
		// The cells of `--idle` in no order, so that a server seldom sees the
		// same cell twice in a short time.
		return func(worker, step int, via func(int) int) int {
			at := cells + 1 + pick(block*1000+worker, step, f.idle)
			path := fmt.Sprintf("/entities/entity-%d", at)
			var got answer
			if name == "wide-get" {
				f.call(via(f.owner(at)), path, nil, &got)
			} else {
				body := payload(fmt.Sprintf("%s-%d-%d-%d", test.Name, block, worker, step))
				f.call(via(f.owner(at)), path, &body, &got)
				f.mu.Lock()
				f.counts[path]++
				f.mu.Unlock()
			}
			f.want(got.Writes > 0, path, got)
			return 1
		}
	case "create":
		// The first write to a new cell claims it, builds its database and
		// proves both.
		return func(worker, step int, via func(int) int) int {
			path := fmt.Sprintf("/entities/new-%d-%d-%d", block+1, worker, step)
			body := payload(path)
			var got answer
			f.call(via((worker+step)%3), path, &body, &got)
			f.mu.Lock()
			f.counts[path]++
			f.mu.Unlock()
			f.want(got.Writes == 1, path, got)
			return 1
		}
	case "counter-get":
		return func(worker, step int, via func(int) int) int {
			at := (worker*7919 + step*104729) % cells
			path := fmt.Sprintf("/entities/entity-%d", at)
			var got answer
			f.call(via(f.owner(at)), path, nil, &got)
			f.mu.Lock()
			want := f.counts[path]
			f.mu.Unlock()
			f.want(got.Writes == want, path, got)
			return 1
		}
	case "cellkv-put":
		return f.put("shelves", "shelves", "shelf-", cells, block)
	case "cellkv-get":
		return f.get("shelves")
	case "cellsql-post":
		return f.post("ledgers", "ledgers", "ledger-", cells, block)
	case "cellsql-get":
		return f.find("ledgers")
	case "kv-put":
		return f.put("kv", "kv", "KV", services, block)
	case "kv-hot":
		return f.put("kv-hot", "kv", "KV", 1, block)
	case "kv-get":
		return f.get("kv")
	case "sql-put":
		return f.put("sql", "sql", "DB", services, block)
	case "sql-hot":
		return f.put("sql-hot", "sql", "DB", 1, block)
	case "sql-get":
		return f.get("sql")
	case "sql-batch":
		return f.post("orders", "orders", "DB", services, block)
	case "sql-find":
		return f.find("orders")
	case "blob-put":
		return func(worker, step int, via func(int) int) int {
			path := fmt.Sprintf("/blobs/o%d-%d", worker, step%slots)
			value := payload(fmt.Sprintf("blob-%d-%d-%d", block, worker, step))
			var got answer
			f.call(via(worker%3), path, &value, &got)
			f.want(got.OK, path, got)
			f.keep("blobs", path, value)
			return 1
		}
	case "blob-get":
		return f.get("blobs")
	case "queue":
		return func(worker, step int, via func(int) int) int {
			at := (worker + step) % queues
			body := payload(fmt.Sprintf("m%d-%d-%d-%d", at, block, worker, step))
			body = strings.Replace(body, ".", " ", 1)
			var got answer
			f.call(via(f.owner(at)), fmt.Sprintf("/queues/Q%d", at), &body, &got)
			f.want(got.OK, "queue", got)
			f.mu.Lock()
			f.messages[at]++
			f.mu.Unlock()
			return 1
		}
	case "workflow":
		return func(worker, step int, via func(int) int) int {
			path := fmt.Sprintf("/flows/f%d-%d-%d", block, worker, step)
			value := payload(path[7:])
			var got answer
			entry := via((worker + step) % 3)
			f.call(entry, path, &value, &got)
			for {
				got = answer{}
				f.call(entry, path, nil, &got)
				if got.Status == "complete" {
					break
				}
				f.want(got.Status == "queued" || got.Status == "running" || got.Status == "waiting", path, got)
				time.Sleep(3 * time.Millisecond)
			}
			f.want(got.Output.Value == value && got.Output.Confirmed, path, got)
			return 1
		}
	case "alarm":
		return func(worker, step int, via func(int) int) int {
			at := worker % cells
			path := fmt.Sprintf("/timers/timer-%d", at)
			body := strconv.Itoa(chain)
			var got answer
			f.call(via(f.owner(at)), path, &body, &got)
			f.mu.Lock()
			f.firings[path] += chain
			want := f.firings[path]
			f.mu.Unlock()
			for got.Left > 0 {
				time.Sleep(3 * time.Millisecond)
				got = answer{}
				f.call(via(f.owner(at)), path, nil, &got)
			}
			f.want(got.Fired == want, path, got)
			return chain
		}
	}
	panic("unknown case " + test.Name)
}

type sample struct {
	begun, done time.Duration
	units       int
}

// Run one slice. Work that begins in the warm-up is not counted.
func (f *fleet) slice(test Case, block int, warm, length time.Duration) map[string]any {
	run := f.operation(test, block)
	samples := make([][]sample, test.Clients)
	var group sync.WaitGroup
	start := time.Now()
	end := warm + length
	for worker := 0; worker < test.Clients; worker++ {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			// Both modes of a case run in one block, so each needs its own IDs.
			identity := worker
			if test.Direct {
				identity += 1000
			}
			for step := 0; time.Since(start) < end; step++ {
				entry := func(owner int) int {
					if test.Direct {
						return owner
					}
					return (worker + step) % 3
				}
				begun := time.Since(start)
				units := run(identity, step, entry)
				samples[worker] = append(samples[worker], sample{begun, time.Since(start), units})
			}
		}(worker)
	}
	group.Wait()
	took := time.Since(start)
	var latencies []int
	finished, total := 0, 0
	for _, batch := range samples {
		for _, s := range batch {
			total += s.units
			if s.begun >= warm {
				latencies = append(latencies, int((s.done - s.begun).Microseconds()))
			}
			if s.done >= warm && s.done < end {
				finished += s.units
			}
		}
	}
	out := map[string]any{"rps": float64(finished) / length.Seconds(), "total": total, "took": took.Seconds(), "at": start.UnixMilli()}
	if strings.HasPrefix(test.Name, "queue") {
		// The consumers finish after the producers stop.
		f.drain()
		out["drain_ms"] = (time.Since(start) - took).Milliseconds()
	}
	sort.Ints(latencies)
	if len(latencies) == 0 {
		latencies = []int{int(took.Microseconds())}
	}
	quantile := func(q float64) int { return latencies[int(math.Ceil(q*float64(len(latencies))))-1] }
	// Latencies in steps of 2%, to pool many slices.
	bins := map[int]int{}
	for _, us := range latencies {
		bins[int(math.Round(math.Log(float64(max(us, 1)))/math.Log(1.02)))]++
	}
	out["count"], out["bins"] = len(latencies), bins
	out["p50"], out["p99"], out["max"] = quantile(.5), quantile(.99), quantile(1)
	return out
}

func (f *fleet) drain() {
	deadline := time.Now().Add(30 * time.Second)
	for at := 0; at < queues; at++ {
		for {
			var got answer
			f.call(f.owner(at), fmt.Sprintf("/tallies/perf-q-%d/seen", at), nil, &got)
			f.mu.Lock()
			sent := f.messages[at]
			f.mu.Unlock()
			f.want(got.Seen <= sent, "tally", got)
			if got.Seen == sent {
				break
			}
			if time.Now().After(deadline) {
				panic(fmt.Sprintf("%s: queue %d delivered %d of %d", f.name, at, got.Seen, sent))
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

func parallel(count, width int, run func(int)) {
	var group sync.WaitGroup
	var next atomic.Int64
	for worker := 0; worker < width; worker++ {
		group.Add(1)
		go func() {
			defer group.Done()
			for {
				at := int(next.Add(1)) - 1
				if at >= count {
					return
				}
				run(at)
			}
		}()
	}
	group.Wait()
}

// Touch every cell through its intended owner first, because the first
// server to use a cell acquires it.
func (f *fleet) seedCells(plan Plan) {
	used := plan.uses
	body := payload("seed")
	count := func(at int) {
		var got answer
		path := fmt.Sprintf("/entities/entity-%d", at)
		f.call(f.owner(at), path, &body, &got)
		f.want(got.Writes == 1, path, got)
		f.mu.Lock()
		f.counts[path]++
		f.mu.Unlock()
	}
	parallel(plan.Idle, 48, func(at int) { count(cells + 1 + at) })
	parallel(cells+1, 6, func(at int) {
		var got answer
		if used("counter", "hot") {
			count(at)
		}
		if at == cells {
			return
		}
		if used("cellkv") {
			path := fmt.Sprintf("/shelves/shelf-%d/seed", at)
			f.call(f.owner(at), path, &body, &got)
			f.keep("shelves", path, body)
		}
		if used("cellsql") {
			f.order("ledgers", "ledgers", "ledger-", at, 0, at, func(owner int) int { return owner }, -1)
		}
		if used("alarm") {
			f.call(f.owner(at), fmt.Sprintf("/timers/timer-%d", at), nil, &got)
		}
	})
	parallel(services, 6, func(at int) {
		var got answer
		if used("kv") {
			path := fmt.Sprintf("/kv/KV%d/seed", at)
			f.call(f.owner(at), path, &body, &got)
			f.keep("kv", path, body)
		}
		if used("sql") {
			f.call(f.owner(at), fmt.Sprintf("/setup/DB%d", at), &body, &got)
			path := fmt.Sprintf("/sql/DB%d/seed", at)
			f.call(f.owner(at), path, &body, &got)
			f.keep("sql", path, body)
			f.order("orders", "orders", "DB", at, 0, at, func(owner int) int { return owner }, -1)
		}
	})
	f.fill(plan, f.write)
	if used("queue") {
		parallel(queues, queues, func(at int) {
			var got answer
			f.call(f.owner(at), fmt.Sprintf("/tallies/perf-q-%d/seen", at), nil, &got)
			f.want(got.Seen == 0, "tally", got)
		})
	}
	if used("blob") {
		var got answer
		f.call(0, "/blobs/seed0", &body, &got)
		f.keep("blobs", "/blobs/seed0", body)
	}
}

// Fill the databases of the used cases with rows that the run leaves alone, or
// check one of those rows in each database.
func (f *fleet) fill(plan Plan, run func(owner int, path, value string)) {
	for family, database := range map[string]struct {
		prefix, kind string
		count        int
	}{"kv": {"KV", "kv", services}, "sql": {"DB", "sql", services}, "shelves": {"shelf-", "cellkv", cells}} {
		if !plan.uses(database.kind) {
			continue
		}
		parallel(database.count, 12, func(at int) {
			for row := 0; row < plan.Fill; row++ {
				path := fmt.Sprintf("/%s/%s%d/fill-%d", family, database.prefix, at, row)
				run(f.owner(at), path, text(path, 32<<10))
			}
		})
	}
}

func (f *fleet) write(owner int, path, value string) {
	var got answer
	f.call(owner, path, &value, &got)
	f.want(got.OK || got.Changes == 1, path, got)
}

// Read the acknowledged state back through a server that does not own it.
func (f *fleet) audit(plan Plan) map[string]int {
	out := map[string]int{}
	f.fill(plan, func(owner int, path, value string) {
		if !strings.HasSuffix(path, fmt.Sprintf("/fill-%d", plan.Fill/2)) {
			return
		}
		var got answer
		f.call((owner+1)%3, path, nil, &got)
		f.want(got.Value != nil && *got.Value == value, path, len(value))
	})
	var paths []string
	for path := range f.counts {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	// Every value of a small run, and an even sample of a long one.
	stride := max(1, len(paths)/3000)
	parallel(len(paths)/stride, 24, func(at int) {
		path := paths[at*stride]
		var got answer
		f.call((f.owner(index(path+"/"))+1)%3, path, nil, &got)
		f.want(got.Writes == f.counts[path], path, got)
	})
	out["counters"], out["counters_read"] = len(paths), len(paths)/stride
	paths = nil
	for path := range f.values {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	stride = max(1, len(paths)/6000)
	parallel(len(paths)/stride, 24, func(at int) {
		path := paths[at*stride]
		var got answer
		f.call((f.owner(index(path))+1)%3, path, nil, &got)
		f.want(got.Value != nil && *got.Value == f.values[path], path, got)
	})
	out["values"], out["values_read"] = len(paths), len(paths)/stride
	paths = nil
	for key := range f.orders {
		paths = append(paths, key)
	}
	parallel(len(paths), 24, func(at int) {
		var got answer
		path := f.orders[paths[at]]
		f.call((f.owner(index(path))+1)%3, path, nil, &got)
		want := f.totals[paths[at]]
		f.want(got.Orders == want[0] && got.Total == want[1], path, got)
	})
	out["accounts"] = len(paths)
	for _, total := range f.totals {
		out["orders"] += total[0]
	}
	for _, sent := range f.messages {
		out["messages"] += sent
	}
	for _, fired := range f.firings {
		out["alarms"] += fired
	}
	return out
}

type usage map[string]float64

// Ask every server what its processes, disk and network have used so far.
func measure(plan Plan) []usage {
	out := make([]usage, 3)
	var pids [3][]string
	for _, fleet := range plan.Fleets {
		for node, pid := range fleet.PIDs {
			pids[node] = append(pids[node], strconv.Itoa(pid))
		}
	}
	parallel(3, 3, func(node int) {
		response, err := http.Get(fmt.Sprintf("http://%s:9100/?pids=%s", plan.Fleets[0].IPs[node], strings.Join(pids[node], ",")))
		check(err)
		defer response.Body.Close()
		check(json.NewDecoder(response.Body).Decode(&out[node]))
	})
	return out
}

func fields(path string) [][]string {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out [][]string
	for _, line := range strings.Split(string(data), "\n") {
		out = append(out, strings.Fields(line))
	}
	return out
}

func number(text string) float64 {
	value, _ := strconv.ParseFloat(text, 64)
	return value
}

func agent(address string) {
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		out := usage{}
		for _, pid := range strings.Split(r.URL.Query().Get("pids"), ",") {
			data, err := os.ReadFile("/proc/" + pid + "/stat")
			if err != nil {
				continue
			}
			rest := strings.Fields(string(data[bytes.LastIndexByte(data, ')')+2:]))
			out["user."+pid], out["system."+pid] = number(rest[11])*10, number(rest[12])*10
			out["faults."+pid] = number(rest[7])
			out["rss."+pid] = number(rest[21]) * float64(os.Getpagesize()) / (1 << 20)
			for _, line := range fields("/proc/" + pid + "/io") {
				if len(line) == 2 && (line[0] == "write_bytes:" || line[0] == "wchar:") {
					out[strings.TrimSuffix(line[0], ":")+"."+pid] = number(line[1])
				}
			}
			tasks, _ := filepath.Glob("/proc/" + pid + "/task/*")
			out["threads."+pid] = float64(len(tasks))
			for _, task := range tasks {
				for _, line := range fields(task + "/status") {
					if len(line) == 2 && strings.HasSuffix(line[0], "ctxt_switches:") {
						out["switches."+pid] += number(line[1])
					}
				}
				// How long threads that could run waited for a CPU, in milliseconds.
				for _, line := range fields(task + "/schedstat") {
					if len(line) == 3 {
						out["delay."+pid] += number(line[1]) / 1e6
					}
				}
			}
		}
		if cpu := fields("/proc/stat"); len(cpu) > 0 {
			for at, name := range []string{"user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"} {
				out["cpu_"+name] = number(cpu[0][at+1]) * 10
			}
		}
		for _, line := range fields("/proc/diskstats") {
			if len(line) >= 20 && line[2] == "vda" {
				out["disk_writes"], out["disk_sectors"] = number(line[7]), number(line[9])
				out["disk_flushes"], out["disk_flush_ms"] = number(line[18]), number(line[19])
			}
		}
		for _, line := range fields("/proc/net/dev") {
			if len(line) > 9 && line[0] != "lo:" && line[0] != "face" {
				out["net_rx"] += number(line[1])
				out["net_tx"] += number(line[9])
			}
		}
		check(json.NewEncoder(w).Encode(out))
	})
	check(http.ListenAndServe(address, nil))
}

func own() float64 {
	var r syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &r))
	return float64(r.Utime.Sec+r.Stime.Sec) + 1e-6*float64(r.Utime.Usec+r.Stime.Usec)
}

func main() {
	if len(os.Args) == 3 && os.Args[1] == "agent" {
		agent(os.Args[2])
	}
	var plan Plan
	check(json.NewDecoder(os.Stdin).Decode(&plan))
	output := json.NewEncoder(os.Stdout)
	ms := func(value int) time.Duration { return time.Duration(value) * time.Millisecond }
	random := rand.New(rand.NewSource(int64(plan.Seed)))
	var fleets []*fleet
	for _, item := range plan.Fleets {
		f := newFleet(item.Name, item.IPs, item.Port, plan.Seed)
		f.idle = plan.Idle
		f.seedCells(plan)
		fleets = append(fleets, f)
	}
	// A read case needs the values of its write case, so the first block
	// keeps the order of the plan. It only warms up.
	for block := 0; block <= plan.Blocks; block++ {
		order := random.Perm(len(plan.Cases))
		if block == 0 {
			sort.Ints(order)
		}
		for _, at := range order {
			test := plan.Cases[at]
			for position, which := range random.Perm(len(fleets)) {
				before, client := measure(plan), own()
				length := ms(plan.Slice)
				if block == 0 {
					length = min(length, 500*time.Millisecond)
				}
				out := fleets[which].slice(test, block, ms(plan.Warm), length)
				after := measure(plan)
				out["client_cores"] = (own() - client) / out["took"].(float64)
				// Work that the servers put off belongs to this slice too.
				time.Sleep(ms(plan.Gap))
				if block == 0 {
					continue
				}
				out["fleet"], out["case"], out["clients"], out["direct"] = fleets[which].name, test.Name, test.Clients, test.Direct
				out["block"], out["position"] = block, position
				out["before"], out["after"], out["settled"] = before, after, measure(plan)
				check(output.Encode(out))
			}
		}
	}
	audits := map[string]any{}
	for _, f := range fleets {
		audits[f.name] = f.audit(plan)
	}
	check(output.Encode(map[string]any{"audit": audits, "end": measure(plan)}))
}
