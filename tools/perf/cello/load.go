// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Independent closed-loop client. Abort on any ambiguous response, never
// replay a write, and verify every counter transition after the phase.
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
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

var ips []string
var primitive string

const keys = 96

var counts [keys + 1]int
var payloads [keys + 1][]byte
var owner [keys + 1]int
var client = &http.Client{
	Transport:     &http.Transport{MaxIdleConnsPerHost: 96, MaxIdleConns: 300, DisableCompression: true},
	Timeout:       12 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

type Response struct {
	Primitive     string
	Writes        int
	PayloadBytes  int `json:"payload_bytes"`
	Node          string
	PayloadSHA256 string `json:"payload_sha256"`
}

func cpu() float64 {
	var r syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &r); err != nil {
		panic(err)
	}
	return float64(r.Utime.Sec+r.Stime.Sec) + 1e-6*float64(r.Utime.Usec+r.Stime.Usec)
}

func payload(phase string, key, id int) []byte {
	out := make([]byte, 256)
	for j := 0; j < 4; j++ {
		h := sha256.Sum256([]byte(fmt.Sprintf("%s-%d-%d-%d", phase, key, id, j)))
		hex.Encode(out[j*64:], h[:])
	}
	return out
}

func call(key, via int, write, audit bool, dataIn []byte) (int, time.Duration) {
	url := fmt.Sprintf("http://%s:8080/cells/entity-%03d", ips[via], key)
	method := "GET"
	var body io.Reader
	if write {
		method = "POST"
		body = bytes.NewReader(dataIn)
	}
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		panic(err)
	}
	if audit {
		req.Header.Set("x-cellule-verify-payload", "sha256")
	}
	if primitive == "sql" {
		mode := "sql"
		if write && counts[key] == 0 {
			mode = "sql-init"
		}
		req.Header.Set("x-cellule-primitive", mode)
	}
	t := time.Now()
	res, err := client.Do(req)
	if err != nil {
		panic(err)
	}
	data, err := io.ReadAll(res.Body)
	elapsed := time.Since(t)
	res.Body.Close()
	if err != nil {
		panic(err)
	}
	var val Response
	if res.StatusCode != 200 || json.Unmarshal(data, &val) != nil || val.PayloadBytes != 256 ||
		(primitive == "sql" && val.Primitive != "sql") || (primitive == "kv" && val.Primitive != "") ||
		val.Node != fmt.Sprintf("n%d", owner[key]+1) || val.Node != res.Header.Get("x-cellule-owner") ||
		(!write && val.Writes != counts[key]) ||
		(audit && val.PayloadSHA256 != fmt.Sprintf("%x", sha256.Sum256(payloads[key]))) {
		panic(fmt.Sprintf("key=%d expected n%d count %d via n%d status=%d body=%.300s", key, owner[key]+1, counts[key], via+1, res.StatusCode, data))
	}
	return val.Writes, elapsed
}

type sample struct {
	key, writes int
	lat         time.Duration
	sent        []byte
	remote      bool
}

// Share one sequence across all clients. Each triple visits the owner and
// both peers, even if a slow client stops midway through a warm-up. Rotate
// the order so a fixed dispatch order doesn't pin clients to one route.
func routeOffset(index uint64) int {
	return int((index%3 + (index/3)%3) % 3)
}

func run(name string, c int, seconds time.Duration, warm bool) {
	hot := name == "serial" || name == "hot"
	write := name != "read"
	var wg sync.WaitGroup
	var routed atomic.Uint64
	samples := make([][]sample, c)
	phase := fmt.Sprintf("%s-%t", name, warm)
	startCPU := cpu()
	start := time.Now()
	end := start.Add(seconds)
	for i := 0; i < c; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; time.Now().Before(end); j++ {
				key := (id + j*c) % keys
				if hot {
					key = keys
				}
				via := owner[key]
				if name == "routed" || name == "read" {
					via = (via + routeOffset(routed.Add(1)-1)) % 3
				}
				var sent []byte
				if write {
					sent = payload(phase, key, j*c+id)
				}
				n, d := call(key, via, write, false, sent)
				samples[id] = append(samples[id], sample{key, n, d, sent, via != owner[key]})
			}
		}(i)
	}
	wg.Wait()
	dur := time.Since(start)
	clientCPU := (cpu() - startCPU) / dur.Seconds()
	remote := 0
	var ts []time.Duration
	last := counts
	var values [keys + 1][]int
	var destinations [3]int
	for _, batch := range samples {
		for _, s := range batch {
			ts = append(ts, s.lat)
			if s.remote {
				remote++
			}
			if write && s.writes > last[s.key] {
				last[s.key] = s.writes
				payloads[s.key] = s.sent
			}
			destinations[owner[s.key]]++
			if write {
				values[s.key] = append(values[s.key], s.writes)
			}
		}
	}
	for k, seq := range values {
		sort.Ints(seq)
		for _, v := range seq {
			counts[k]++
			if counts[k] != v {
				panic(fmt.Sprintf("wrong counter %d: expected=%d got=%d", k, counts[k], v))
			}
		}
	}
	sort.Slice(ts, func(i, j int) bool { return ts[i] < ts[j] })
	if len(ts) == 0 {
		panic("empty phase")
	}
	pct := func(q float64) float64 { return float64(ts[int(math.Ceil(q*float64(len(ts))))-1]) / 1e6 }
	emit(map[string]any{
		"case": name, "warm": warm, "clients": c, "count": len(ts),
		"client_cores": clientCPU, "remote": remote, "by_owner": destinations,
		"seconds": dur.Seconds(), "rps": float64(len(ts)) / dur.Seconds(),
		"p50_ms": pct(.5), "p95_ms": pct(.95), "p99_ms": pct(.99), "max_ms": pct(1),
	})
}

func all(seed bool) {
	var wg sync.WaitGroup
	for j := 0; j < 6; j++ {
		wg.Add(1)
		go func(j int) {
			defer wg.Done()
			for k := j; k <= keys; k += 6 {
				if seed {
					n, _ := call(k, owner[k], true, false, payloads[k])
					if n != 1 {
						panic("unclean bucket")
					}
					counts[k] = 1
				}
				call(k, (owner[k]+1)%3, false, true, nil)
			}
		}(j)
	}
	wg.Wait()
}

func emit(value any) {
	if err := json.NewEncoder(os.Stdout).Encode(value); err != nil {
		panic(err)
	}
}

func main() {
	if len(os.Args) != 8 {
		panic("usage: load seconds rotation full|serial kv|sql ip1 ip2 ip3")
	}
	secs, err := strconv.Atoi(os.Args[1])
	if err != nil || secs < 1 || secs > 300 {
		panic("bad duration")
	}
	offset, err := strconv.Atoi(os.Args[2])
	if err != nil || offset < 0 || offset > 2 {
		panic("bad owner rotation")
	}
	if os.Args[3] != "full" && os.Args[3] != "serial" {
		panic("bad suite")
	}
	primitive = os.Args[4]
	if primitive != "kv" && primitive != "sql" {
		panic("bad storage primitive")
	}
	ips = os.Args[5:]
	for _, ip := range ips {
		if net.ParseIP(ip).To4() == nil {
			panic("expected IPv4")
		}
	}
	for k := 0; k <= keys; k++ {
		owner[k] = (k + offset) % 3
		payloads[k] = payload("seed", k, 0)
	}
	all(true)
	for _, v := range []struct {
		name string
		c    int
	}{{"serial", 1}, {"hot", 16}, {"direct", 24}, {"routed", 24}, {"read", 24}} {
		if os.Args[3] == "serial" && v.name != "serial" {
			continue
		}
		run(v.name, v.c, time.Second, true)
		run(v.name, v.c, time.Duration(secs)*time.Second, false)
	}
	all(false)
	emit(map[string]any{"primitive": primitive, "verified_entities": len(counts), "final_counts": counts})
}
