package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	if os.Getenv("CITYVERSE_OFFLINE_CONTINUOUS_HARNESS") == "1" && filepath.Base(os.Args[0]) != "iperf3" {
		runContinuousHarness()
		return
	}
	if os.Getenv("CITYVERSE_OFFLINE_CONTINUOUS_CHILD") == "1" && filepath.Base(os.Args[0]) == "iperf3" {
		if os.Getenv("CITYVERSE_OFFLINE_CONTINUOUS_HARNESS") == "1" {
			runMockContinuousIperf()
			return
		}
		args := strings.Join(os.Args[1:], " ")
		if !strings.Contains(args, "-t 0") || !strings.Contains(args, "--json-stream --forceflush") {
			os.Exit(9)
		}
		done := make(chan os.Signal, 1)
		signal.Notify(done, syscall.SIGINT)
		tick := time.NewTicker(20 * time.Millisecond)
		for {
			select {
			case <-done:
				os.Exit(0)
			case <-tick.C:
				fmt.Println(`{"event":"interval","data":{"native":true}}`)
			}
		}
	}
	os.Exit(m.Run())
}
func continuousFixture(t *testing.T) (*manager, request, string) {
	t.Helper()
	root := t.TempDir()
	bin := t.TempDir()
	source, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	b, e := os.ReadFile(source)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(bin, "iperf3"), b, 0700); e != nil {
		t.Fatal(e)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	t.Setenv("CITYVERSE_OFFLINE_CONTINUOUS_CHILD", "1")
	boot, e := read("/proc/sys/kernel/random/boot_id", 64)
	if e != nil {
		t.Fatal(e)
	}
	netns, e := os.Readlink("/proc/self/ns/net")
	if e != nil {
		t.Fatal(e)
	}
	m := &manager{uid: "ue-uid", pod: "ue-pod", namespace: "city", boot: strings.TrimSpace(string(boot)), netns: netns, locks: map[string]*tokenLock{}}
	r := continuousReservation{reservation: reservation{Token: strings.Repeat("a", 32), Schema: "cityverse.continuous/v1", SelectedRole: "client", SelectedUID: m.uid, SelectedBoot: m.boot, SelectedNetns: m.netns, Roles: []role{{Role: "client", Pod: m.pod, Namespace: m.namespace, UID: m.uid, Boot: m.boot, Netns: m.netns}}}, RoundID: "run-a", Generation: 1, Interval: 1, Jobs: []continuousBinding{{Key: "flow-a", Endpoint: "127.0.0.1", Port: 5201, UEIP: "127.0.0.1", Tun: "uesimtun0", Direction: "ul", OfferedKbps: 100, UEPod: m.pod, UEUID: m.uid, ReceiverPod: "app", ReceiverUID: "app-uid"}}}
	raw, _ := json.Marshal(r)
	return m, request{Mode: "continuous", Action: "start", Encoded: base64.StdEncoding.EncodeToString(raw), PodUID: m.uid, Timeout: 2}, root
}
func TestContinuousNativeLifetimeCursorAndStop(t *testing.T) {
	m, q, root := continuousFixture(t)
	out, e := m.continuous(context.Background(), q, root)
	if e != nil {
		t.Fatal(e)
	}
	var initial struct {
		Process continuousProcess `json:"process"`
		State   string            `json:"state"`
	}
	json.Unmarshal([]byte(out), &initial)
	t.Cleanup(func() {
		q.Action = "stop"
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		m.continuous(ctx, q, root)
	})
	if initial.State != "RUNNING" || !continuousAlive(initial.Process) {
		t.Fatal(out)
	}
	if _, e = m.continuous(context.Background(), q, root); e == nil {
		t.Fatal("same token launched twice")
	}
	changed, _, _ := m.continuousReservation(q)
	changed.Token = strings.Repeat("c", 32)
	changedRaw, _ := json.Marshal(changed)
	duplicate := q
	duplicate.Encoded = base64.StdEncoding.EncodeToString(changedRaw)
	if _, e = m.continuous(context.Background(), duplicate, root); e == nil {
		t.Fatal("same job key launched with a fresh token")
	}
	// A different manager instance reads the exact durable reservation; no start.
	cold := *m
	cold.locks = map[string]*tokenLock{}
	q.Action = "read"
	var receipt struct {
		Cursor  int64             `json:"cursor"`
		Lines   []string          `json:"lines"`
		Process continuousProcess `json:"process"`
	}
	until := time.Now().Add(3 * time.Second)
	for {
		out, e = cold.continuous(context.Background(), q, root)
		if e != nil {
			t.Fatal(e)
		}
		json.Unmarshal([]byte(out), &receipt)
		if len(receipt.Lines) > 0 || time.Now().After(until) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(receipt.Lines) == 0 || receipt.Cursor <= 0 || receipt.Process != initial.Process {
		t.Fatal(out)
	}
	for _, line := range receipt.Lines {
		if line != "{\"event\":\"interval\",\"data\":{\"native\":true}}\n" {
			t.Fatal(line)
		}
	}
	q.Epoch = receipt.Cursor + 100000
	if _, e = cold.continuous(context.Background(), q, root); e == nil {
		t.Fatal("future cursor accepted")
	}
	q.Action = "stop"
	q.Epoch = 0
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	out, e = m.continuous(ctx, q, root)
	if e != nil {
		t.Fatal(e)
	}
	var stopped struct {
		State  string `json:"state"`
		Absent bool   `json:"absenceProven"`
	}
	json.Unmarshal([]byte(out), &stopped)
	if stopped.State != "STOPPED" || !stopped.Absent {
		t.Fatal(out)
	}
	q.Action = "start"
	if _, e = m.continuous(context.Background(), q, root); e == nil {
		t.Fatal("terminal token reused")
	}
}
func TestContinuousUnknownDoesNotResend(t *testing.T) {
	m, q, root := continuousFixture(t)
	r, raw, e := m.continuousReservation(q)
	if e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(root, "cityverse-continuous-"+r.Token)
	os.Mkdir(dir, 0700)
	os.WriteFile(filepath.Join(dir, "reservation.json"), raw, 0600)
	for _, action := range []string{"start", "status", "read", "stop"} {
		q.Action = action
		if _, e = m.continuous(context.Background(), q, root); e == nil {
			t.Fatal("unknown accepted", action)
		}
	}
}

func TestCensusSeparatesDestinationAndBoundSource(t *testing.T) {
	m, proc, state := censusFixture(t)
	pid := "999999"
	dir := filepath.Join(proc, pid)
	os.Mkdir(dir, 0700)
	fields := make([]string, 20)
	for i := range fields {
		fields[i] = "1"
	}
	fields[0], fields[2], fields[19] = "S", pid, "123"
	os.WriteFile(filepath.Join(dir, "stat"), []byte(pid+" (iperf3) "+strings.Join(fields, " ")), 0600)
	args := []string{"iperf3", "-c", "203.0.113.1", "-B", "127.0.0.1", "-p", "5201", "--bind-dev", "lo"}
	os.WriteFile(filepath.Join(dir, "cmdline"), []byte(strings.Join(args, "\x00")+"\x00"), 0600)
	out, err := m.census(context.Background(), proc, state)
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Processes []map[string]string `json:"processes"`
		Jobs      []any               `json:"jobs"`
		Active    int                 `json:"activeJobs"`
	}
	json.Unmarshal([]byte(out), &result)
	if len(result.Processes) != 1 || result.Processes[0]["address"] != "203.0.113.1" || result.Processes[0]["sourceAddress"] != "127.0.0.1" || result.Processes[0]["jobRef"] != "" || len(result.Jobs) != 0 || result.Active != 0 {
		t.Fatal(out)
	}
	args[4] = "127.0.0.2"
	os.WriteFile(filepath.Join(dir, "cmdline"), []byte(strings.Join(args, "\x00")+"\x00"), 0600)
	if _, err = m.census(context.Background(), proc, state); err == nil {
		t.Fatal("foreign bound source accepted")
	}
}

func TestContinuousCensusRequiresExactChildAndGroup(t *testing.T) {
	m, q, root := continuousFixture(t)
	out, err := m.continuous(context.Background(), q, root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		q.Action = "stop"
		ctx, c := context.WithTimeout(context.Background(), time.Second)
		defer c()
		m.continuous(ctx, q, root)
	})
	var receipt struct {
		Process continuousProcess `json:"process"`
	}
	json.Unmarshal([]byte(out), &receipt)
	r, _, _ := m.continuousReservation(q)
	p := receipt.Process
	j := r.Jobs[0]
	process := map[string]string{"pid": strconv.Itoa(p.PID), "startTicks": p.Start, "processGroup": p.Group, "mode": "client", "address": j.Endpoint, "port": strconv.Itoa(j.Port), "sourceAddress": j.UEIP, "interface": j.Tun}
	job, err := m.continuousCensus(root, "cityverse-continuous-"+r.Token, []map[string]string{process})
	if err != nil {
		t.Fatal(err)
	}
	if process["jobRef"] != digest([]byte(r.Token)) || process["roundId"] != r.RoundID || job["state"] != "RUNNING" {
		t.Fatal(job, process)
	}
	process["startTicks"] = "999999"
	if _, err = m.continuousCensus(root, "cityverse-continuous-"+r.Token, []map[string]string{process}); err == nil {
		t.Fatal("foreign child accepted")
	}
	process["startTicks"] = p.Start
	process["processGroup"] = "999999"
	if _, err = m.continuousCensus(root, "cityverse-continuous-"+r.Token, []map[string]string{process}); err == nil {
		t.Fatal("foreign group accepted")
	}
}
