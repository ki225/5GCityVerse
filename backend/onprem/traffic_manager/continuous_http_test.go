package main

// Offline integration harness: real manager HTTP handler, durable reservation,
// child execution and process census. Only Pod/network boundaries and iperf
// traffic counters are controlled fixtures; no TUN, cluster or live DB is used.
import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

func encodeHarness(raw []byte) string { return base64.StdEncoding.EncodeToString(raw) }

func offlineReceiverStream(m *manager, root, receiver string) ([]byte, error) {
	if receiver == "" {
		return nil, fmt.Errorf("receiver pod required")
	}
	files, err := filepath.Glob(filepath.Join(m.observationStateRoot, "cityverse-continuous-*", "state.json"))
	if err != nil {
		return nil, err
	}
	var matches []string
	for _, file := range files {
		raw, e := os.ReadFile(filepath.Join(filepath.Dir(file), "reservation.json"))
		var reservation continuousReservation
		if e != nil || json.Unmarshal(raw, &reservation) != nil {
			return nil, fmt.Errorf("unknown reservation")
		}
		for _, job := range reservation.Jobs {
			if job.ReceiverPod == receiver {
				matches = append(matches, file)
			}
		}
	}
	if len(matches) != 1 {
		return nil, fmt.Errorf("no unique receiver reservation")
	}
	raw, err := os.ReadFile(matches[0])
	var state continuousState
	if err != nil || json.Unmarshal(raw, &state) != nil || state.Process.PID <= 0 {
		return nil, fmt.Errorf("unknown receiver process")
	}
	return os.ReadFile(filepath.Join(root, fmt.Sprintf("server-%d.jsonl", state.Process.PID)))
}

func runContinuousHarness() {
	input := bufio.NewScanner(os.Stdin)
	input.Buffer(make([]byte, 4096), 1048576)
	if !input.Scan() {
		panic("harness configuration missing")
	}
	var config struct {
		Pods []struct {
			UID       string `json:"podUid"`
			Pod       string `json:"pod"`
			Namespace string `json:"namespace"`
			IP        string `json:"ueIp"`
			Tun       string `json:"tun"`
		} `json:"pods"`
	}
	if json.Unmarshal(input.Bytes(), &config) != nil || len(config.Pods) == 0 {
		panic("invalid harness configuration")
	}
	root, err := os.MkdirTemp("", "cityverse-continuous-http-")
	if err != nil {
		panic(err)
	}
	// Keep this unique offline evidence directory for the caller's audit.
	bin := filepath.Join(root, "bin")
	os.Mkdir(bin, 0700)
	self, _ := os.Executable()
	b, err := os.ReadFile(self)
	if err != nil {
		panic(err)
	}
	if err = os.WriteFile(filepath.Join(bin, "iperf3"), b, 0700); err != nil {
		panic(err)
	}
	os.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	os.Setenv("CITYVERSE_OFFLINE_CONTINUOUS_CHILD", "1")
	os.Setenv("CITYVERSE_OFFLINE_STREAM_ROOT", root)
	managers := map[string]*manager{}
	for i, p := range config.Pods {
		m, err := newManager(p.UID, p.Pod, p.Namespace)
		if err != nil {
			panic(err)
		}
		m.observationStateRoot = filepath.Join(root, fmt.Sprintf("state-%d", i))
		m.observationProcRoot = filepath.Join(root, fmt.Sprintf("proc-%d", i))
		os.Mkdir(m.observationStateRoot, 0700)
		os.Mkdir(m.observationProcRoot, 0700)
		ip, tun := p.IP, p.Tun
		m.interfaceAddresses = func(name string) ([]string, error) {
			if name != tun {
				return nil, fmt.Errorf("offline interface unavailable")
			}
			return []string{ip}, nil
		}
		managers[p.UID] = m
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	var lock sync.Mutex
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lock.Lock()
		defer lock.Unlock()
		if r.Method == "GET" && r.URL.Path == "/offline/clock" {
			m := managers[r.URL.Query().Get("podUid")]
			if m == nil {
				http.Error(w, "unknown pod", 400)
				return
			}
			clock, err := continuousClock(m.boot)
			if err != nil {
				http.Error(w, "clock unavailable", 409)
				return
			}
			json.NewEncoder(w).Encode(clock)
			return
		}
		if r.Method == "GET" && r.URL.Path == "/offline/server" {
			m := managers[r.URL.Query().Get("podUid")]
			if m == nil {
				http.Error(w, "unknown pod", 400)
				return
			}
			data, err := offlineReceiverStream(m, root, r.URL.Query().Get("receiverPod"))
			if err != nil {
				http.Error(w, "no raw stream", 409)
				return
			}
			w.Write(data)
			return
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
		if err != nil {
			http.Error(w, "body unavailable", 400)
			return
		}
		var q request
		if json.Unmarshal(raw, &q) != nil {
			http.Error(w, "bad request", 400)
			return
		}
		m := managers[q.PodUID]
		if m == nil {
			http.Error(w, "unknown pod", 400)
			return
		}
		if q.Action == "census" {
			if err = refreshHarnessProc(m); err != nil {
				http.Error(w, "offline proc unavailable", 409)
				return
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(raw))
		m.ServeHTTP(w, r)
	})}
	ready := map[string]any{"host": "127.0.0.1", "port": listener.Addr().(*net.TCPAddr).Port, "root": root, "pods": map[string]any{}}
	for uid, m := range managers {
		ready["pods"].(map[string]any)[uid] = map[string]string{"bootId": m.boot, "netns": m.netns, "scriptSha256": m.tunedSHA}
	}
	json.NewEncoder(os.Stdout).Encode(ready)
	go server.Serve(listener)
	for input.Scan() {
		if input.Text() == "stop" {
			break
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cleanupErrors := []string{}
	cleanupReceipts := []json.RawMessage{}
	if err := server.Shutdown(ctx); err != nil {
		cleanupErrors = append(cleanupErrors, err.Error())
	}
	for _, m := range managers {
		paths, globErr := filepath.Glob(filepath.Join(m.observationStateRoot, "cityverse-continuous-*", "reservation.json"))
		if globErr != nil {
			cleanupErrors = append(cleanupErrors, globErr.Error())
		}
		for _, p := range paths {
			raw, readErr := os.ReadFile(p)
			if readErr != nil {
				cleanupErrors = append(cleanupErrors, readErr.Error())
				continue
			}
			q := request{Mode: "continuous", Action: "stop", Encoded: encodeHarness(raw), PodUID: m.uid, Timeout: 5}
			receipt, stopErr := m.continuous(ctx, q, m.observationStateRoot)
			if stopErr != nil {
				cleanupErrors = append(cleanupErrors, stopErr.Error())
				continue
			}
			var proof struct {
				State  string `json:"state"`
				Absent bool   `json:"absenceProven"`
			}
			if json.Unmarshal([]byte(receipt), &proof) != nil || proof.State != "STOPPED" || !proof.Absent {
				cleanupErrors = append(cleanupErrors, "exact reservation stop lacks native absence proof")
			}
			cleanupReceipts = append(cleanupReceipts, json.RawMessage(receipt))
		}
	}
	json.NewEncoder(os.Stdout).Encode(map[string]any{"cleanupReceipts": cleanupReceipts, "cleanupErrors": cleanupErrors})
	if len(cleanupErrors) != 0 {
		os.Exit(1)
	}
}
func refreshHarnessProc(m *manager) error {
	entries, _ := os.ReadDir(m.observationProcRoot)
	for _, e := range entries {
		os.RemoveAll(filepath.Join(m.observationProcRoot, e.Name()))
	}
	pids := []int{os.Getpid()}
	states, _ := filepath.Glob(filepath.Join(m.observationStateRoot, "cityverse-continuous-*", "state.json"))
	for _, path := range states {
		raw, _ := os.ReadFile(path)
		var s continuousState
		if json.Unmarshal(raw, &s) == nil {
			pids = append(pids, s.Process.PID)
		}
	}
	for _, pid := range pids {
		dir := filepath.Join(m.observationProcRoot, strconv.Itoa(pid))
		stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		os.Mkdir(dir, 0700)
		os.WriteFile(filepath.Join(dir, "stat"), stat, 0600)
		cmd, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		os.WriteFile(filepath.Join(dir, "cmdline"), cmd, 0600)
	}
	return nil
}
func runMockContinuousIperf() {
	value := func(key string) string {
		for i := 1; i+1 < len(os.Args); i++ {
			if os.Args[i] == key {
				return os.Args[i+1]
			}
		}
		return ""
	}
	rate, _ := strconv.ParseFloat(value("-b"), 64)
	interval, _ := strconv.Atoi(value("-i"))
	if interval < 1 {
		interval = 1
	}
	port, _ := strconv.Atoi(value("-p"))
	reverse := 0
	for _, v := range os.Args {
		if v == "-R" {
			reverse = 1
		}
	}
	if value("-t") != "0" {
		os.Exit(9)
	}
	server, err := os.OpenFile(filepath.Join(os.Getenv("CITYVERSE_OFFLINE_STREAM_ROOT"), fmt.Sprintf("server-%d.jsonl", os.Getpid())), os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		panic(err)
	}
	defer server.Close()
	up, _ := os.ReadFile("/proc/uptime")
	mono, _ := strconv.ParseFloat(strings.Fields(string(up))[0], 64)
	wall := float64(time.Now().UnixNano()) / 1e9
	start := map[string]any{"event": "start", "data": map[string]any{"cookie": fmt.Sprintf("offline-%d", os.Getpid()), "timestamp": map[string]any{"timesecs": wall}, "test_start": map[string]any{"protocol": "UDP", "reverse": reverse}, "connected": []any{map[string]any{"local_host": value("-B"), "remote_host": value("-c"), "remote_port": port}}, "accounting_timestamp": map[string]any{"schema": "cityverse.iperf-accounting/v2", "clock": "CLOCK_BOOTTIME", "before_usec": int64(mono * 1e6), "after_usec": int64(mono*1e6) + 10000}}}
	json.NewEncoder(os.Stdout).Encode(start)
	json.NewEncoder(server).Encode(start)
	server.Sync()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT)
	ticker := time.NewTicker(time.Duration(interval) * time.Second)
	defer ticker.Stop()
	elapsed := 0
	for {
		select {
		case <-signals:
			return
		case <-ticker.C:
			sum := map[string]any{"start": elapsed, "end": elapsed + interval, "seconds": interval, "bytes": int64(rate * float64(interval) / 8), "bits_per_second": rate, "sender": reverse == 0, "packets": int64(rate * float64(interval) / 8 / 1200), "lost_packets": 0, "jitter_ms": 0}
			json.NewEncoder(os.Stdout).Encode(map[string]any{"event": "interval", "data": map[string]any{"sum": sum}})
			sum["sender"] = reverse != 0
			json.NewEncoder(server).Encode(map[string]any{"event": "interval", "data": map[string]any{"sum": sum}})
			server.Sync()
			elapsed += interval
		}
	}
}
