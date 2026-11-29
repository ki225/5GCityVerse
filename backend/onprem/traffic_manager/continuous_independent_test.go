package main

// Independent authority/state negative tests. No cluster or iperf process is
// started here; deliberately torn state is never evidence of successful work.
import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func independentContinuous(t *testing.T) (*manager, continuousReservation, request) {
	t.Helper()
	m := &manager{uid: "independent-uid", pod: "independent-pod", namespace: "offline", boot: "boot-1", netns: "net:[1]", locks: map[string]*tokenLock{}, children: map[int]bool{}}
	r := continuousReservation{reservation: reservation{Token: strings.Repeat("a", 32), Schema: "cityverse.continuous/v1", SelectedRole: "client", SelectedUID: m.uid, SelectedBoot: m.boot, SelectedNetns: m.netns,
		Roles: []role{{Role: "client", Pod: m.pod, Namespace: m.namespace, UID: m.uid, Boot: m.boot, Netns: m.netns}}}, RoundID: "independent-run", Generation: 1, Interval: 1,
		Jobs: []continuousBinding{{Key: "key-1", Endpoint: "192.0.2.2", Port: 5201, UEIP: "192.0.2.1", Tun: "uesimtun0", Direction: "ul", OfferedKbps: 10, UEPod: m.pod, UEUID: m.uid, ReceiverPod: "app-pod", ReceiverUID: "app-uid"}}}
	return m, r, request{Mode: "continuous", Action: "status", PodUID: m.uid, Timeout: 1}
}

func TestIndependentContinuousNativeLostReplyIdentityCursorAndAbsence(t *testing.T) {
	m, q, root := continuousFixture(t)
	// Real manager starts the actual isolated fixture child. Discard the reply,
	// simulating its loss after dispatch rather than fabricating a successful job.
	if _, err := m.continuous(context.Background(), q, root); err != nil {
		t.Fatal(err)
	}
	r, raw, err := m.continuousReservation(q)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "cityverse-continuous-"+r.Token)
	state, err := continuousLoad(dir, raw)
	if err != nil {
		t.Fatal(err)
	}
	process := state.Process
	t.Cleanup(func() {
		syscall.Kill(process.PID, syscall.SIGCONT)
		original, _ := continuousLoad(dir, raw)
		original.Process = process
		original.State = "RUNNING"
		continuousSave(dir, original)
		q.Action = "stop"
		q.Epoch = 0
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, e := m.continuous(ctx, q, root); e != nil {
			syscall.Kill(process.PID, syscall.SIGKILL)
			t.Error("cleanup", e)
		}
	})
	cold := &manager{uid: m.uid, pod: m.pod, namespace: m.namespace, boot: m.boot, netns: m.netns, locks: map[string]*tokenLock{}}
	q.Action = "status"
	out, err := cold.continuous(context.Background(), q, root)
	if err != nil {
		t.Fatal(err)
	}
	var receipt struct {
		Process continuousProcess `json:"process"`
		Cursor  int64             `json:"cursor"`
		Lines   []string          `json:"lines"`
	}
	if json.Unmarshal([]byte(out), &receipt) != nil || receipt.Process != process {
		t.Fatal("cold status lost original process", out)
	}
	q.Action = "start"
	if _, err := cold.continuous(context.Background(), q, root); err == nil {
		t.Fatal("lost reply resent start")
	}
	// Quiesce the actual child, not the manager, to test repeat/EOF deterministically.
	until := time.Now().Add(2 * time.Second)
	for {
		observed, e := continuousLoad(dir, raw)
		if e != nil {
			t.Fatal(e)
		}
		if observed.Cursor > 0 {
			break
		}
		if time.Now().After(until) {
			t.Fatal("native child emitted no stream before deadline")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := syscall.Kill(process.PID, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)
	// The old writer must not race fault injection. A real cold restart has no
	// old manager goroutine; keep its token fenced while the cold instance reads.
	release, e := m.acquireToken(context.Background(), r.Token)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	q.Action = "read"
	q.Epoch = 0
	first, err := cold.continuous(context.Background(), q, root)
	if err != nil {
		t.Fatal(err)
	}
	if json.Unmarshal([]byte(first), &receipt) != nil || len(receipt.Lines) == 0 {
		t.Fatal("missing native stream", first)
	}
	cursor := receipt.Cursor
	lines := strings.Join(receipt.Lines, "")
	if int64(len(lines)) != cursor || len(lines) > 327680 {
		t.Fatal("invalid byte cursor/bounds")
	}
	again, err := cold.continuous(context.Background(), q, root)
	if err != nil {
		t.Fatal(err)
	}
	json.Unmarshal([]byte(again), &receipt)
	if receipt.Cursor != cursor || strings.Join(receipt.Lines, "") != lines {
		t.Fatal("repeated read consumed or duplicated data")
	}
	q.Epoch = cursor
	out, err = cold.continuous(context.Background(), q, root)
	if err != nil {
		t.Fatal(err)
	}
	json.Unmarshal([]byte(out), &receipt)
	if receipt.Cursor != cursor || len(receipt.Lines) != 0 {
		t.Fatal("EOF advanced or replayed", out)
	}
	for _, bad := range []int64{1, cursor + 1} {
		q.Epoch = bad
		if _, err := cold.continuous(context.Background(), q, root); err == nil {
			t.Fatal("non-boundary cursor accepted", bad)
		}
	}
	q.Action = "status"
	q.Epoch = 0
	state, err = continuousLoad(dir, raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"pid", "start", "group", "claimed-absence"} {
		altered := state
		switch field {
		case "pid":
			altered.Process.PID++
		case "start":
			altered.Process.Start = "0"
		case "group":
			altered.Process.Group = "0"
		case "claimed-absence":
			altered.State = "STOPPED"
		}
		if err := continuousSave(dir, altered); err != nil {
			t.Fatal(err)
		}
		if _, err := cold.continuous(context.Background(), q, root); err == nil {
			t.Fatal("invalid native identity/absence trusted", field)
		}
		if !continuousAlive(process) {
			t.Fatal("negative read killed the real owned process", field)
		}
		if err := continuousSave(dir, state); err != nil {
			t.Fatal(err)
		}
	}
}
func independentEncoded(t *testing.T, r continuousReservation) string {
	t.Helper()
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(raw)
}
func TestIndependentContinuousExactAuthority(t *testing.T) {
	changes := map[string]func(*continuousReservation){
		"uid":             func(r *continuousReservation) { r.SelectedUID = "foreign" },
		"boot":            func(r *continuousReservation) { r.SelectedBoot = "foreign" },
		"netns":           func(r *continuousReservation) { r.SelectedNetns = "net:[2]" },
		"role":            func(r *continuousReservation) { r.SelectedRole = "server" },
		"namespace":       func(r *continuousReservation) { r.Roles[0].Namespace = "foreign" },
		"pod":             func(r *continuousReservation) { r.Roles[0].Pod = "foreign" },
		"duplicate-owner": func(r *continuousReservation) { r.Roles = append(r.Roles, r.Roles[0]) },
		"empty-run":       func(r *continuousReservation) { r.RoundID = "" },
		"generation":      func(r *continuousReservation) { r.Generation = 0 },
		"binding-uid":     func(r *continuousReservation) { r.Jobs[0].UEUID = "foreign" },
		"binding-pod":     func(r *continuousReservation) { r.Jobs[0].UEPod = "foreign" },
	}
	for name, change := range changes {
		t.Run(name, func(t *testing.T) {
			m, r, q := independentContinuous(t)
			q.Encoded = independentEncoded(t, r)
			if _, _, err := m.continuousReservation(q); err != nil {
				t.Fatal("positive contract", err)
			}
			change(&r)
			q.Encoded = independentEncoded(t, r)
			if _, _, err := m.continuousReservation(q); err == nil {
				t.Fatal("foreign authority accepted")
			}
		})
	}
}
func TestIndependentContinuousTornDispatchColdRestartNeverResends(t *testing.T) {
	m, r, q := independentContinuous(t)
	root := t.TempDir()
	dir := filepath.Join(root, "cityverse-continuous-"+r.Token)
	q.Encoded = independentEncoded(t, r)
	raw, _ := base64.StdEncoding.DecodeString(q.Encoded)
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "reservation.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	// A committed reservation without process receipt is intentionally unknown.
	for _, action := range []string{"status", "read", "start", "stop"} {
		cold := &manager{uid: m.uid, pod: m.pod, namespace: m.namespace, boot: m.boot, netns: m.netns, locks: map[string]*tokenLock{}, children: map[int]bool{}}
		q.Action = action
		if _, err := cold.continuous(context.Background(), q, root); err == nil {
			t.Fatalf("torn dispatch became success: %s", action)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 {
			t.Fatalf("unknown receipt was rewritten: %v %v", entries, err)
		}
	}
	after, _ := os.Stat(path)
	stored, _ := os.ReadFile(path)
	if !before.ModTime().Equal(after.ModTime()) || string(stored) != string(raw) {
		t.Fatal("readback changed original reservation")
	}
	for _, change := range []func(*continuousReservation){func(r *continuousReservation) { r.RoundID = "foreign-run" }, func(r *continuousReservation) { r.Generation++ }} {
		altered := r
		change(&altered)
		q.Action = "status"
		q.Encoded = independentEncoded(t, altered)
		if _, err := m.continuous(context.Background(), q, root); err == nil {
			t.Fatal("foreign run/generation adopted reservation")
		}
	}
}
