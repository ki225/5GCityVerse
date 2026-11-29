package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestOfflineReceiverStreamsRetainStoppedAndSelectNewReservation(t *testing.T) {
	m, first, root := continuousFixture(t)
	m.observationStateRoot = root
	t.Setenv("CITYVERSE_OFFLINE_CONTINUOUS_HARNESS", "1")
	t.Setenv("CITYVERSE_OFFLINE_STREAM_ROOT", root)
	start := func(q request) continuousProcess {
		t.Helper()
		raw, err := m.continuous(context.Background(), q, root)
		if err != nil {
			t.Fatal(err)
		}
		var result struct {
			Process continuousProcess `json:"process"`
		}
		if json.Unmarshal([]byte(raw), &result) != nil {
			t.Fatal(raw)
		}
		t.Cleanup(func() {
			q.Action = "stop"
			raw, err := m.continuous(context.Background(), q, root)
			var proof struct {
				Absent bool `json:"absenceProven"`
			}
			if err != nil || json.Unmarshal([]byte(raw), &proof) != nil || !proof.Absent {
				t.Errorf("exact child cleanup failed: %s %v", raw, err)
			}
		})
		until := time.Now().Add(time.Second)
		for {
			b, _ := os.ReadFile(filepath.Join(root, fmt.Sprintf("server-%d.jsonl", result.Process.PID)))
			if len(b) > 0 {
				break
			}
			if time.Now().After(until) {
				t.Fatal("native child raw stream missing")
			}
			time.Sleep(time.Millisecond)
		}
		return result.Process
	}
	oldProcess := start(first)
	stop := first
	stop.Action = "stop"
	if _, err := m.continuous(context.Background(), stop, root); err != nil {
		t.Fatal(err)
	}
	r, _, err := m.continuousReservation(first)
	if err != nil {
		t.Fatal(err)
	}
	r.Token, r.RoundID = strings.Repeat("b", 32), "run-b"
	r.Jobs[0].Key, r.Jobs[0].ReceiverPod, r.Jobs[0].ReceiverUID = "flow-b", "app-b", "app-b-uid"
	raw, _ := json.Marshal(r)
	second := first
	second.Encoded = base64.StdEncoding.EncodeToString(raw)
	newProcess := start(second)
	for pod, process := range map[string]continuousProcess{"app": oldProcess, "app-b": newProcess} {
		actual, err := offlineReceiverStream(m, root, pod)
		expected, readErr := os.ReadFile(filepath.Join(root, fmt.Sprintf("server-%d.jsonl", process.PID)))
		if err != nil || readErr != nil || !bytes.Equal(actual, expected) ||
			!bytes.Contains(actual, []byte(fmt.Sprintf("offline-%d", process.PID))) {
			t.Fatal(pod, err, readErr)
		}
	}
	for _, pod := range []string{"", "wrong-pod"} {
		if _, err := offlineReceiverStream(m, root, pod); err == nil {
			t.Fatal("unknown receiver accepted")
		}
	}
	// A second real reservation for the same receiver is ambiguous, even when
	// an older reservation stopped; no latest-job or token-order fallback.
	r.Token, r.RoundID, r.Jobs[0].Key = strings.Repeat("c", 32), "run-c", "flow-c"
	raw, _ = json.Marshal(r)
	third := first
	third.Encoded = base64.StdEncoding.EncodeToString(raw)
	start(third)
	if _, err := offlineReceiverStream(m, root, "app-b"); err == nil {
		t.Fatal("ambiguous receiver accepted")
	}
}
