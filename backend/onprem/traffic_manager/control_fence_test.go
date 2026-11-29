package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"
)

func TestContinuousReadOnlyHTTPDoesNotChangeNativeFence(t *testing.T) {
	m, q, root := continuousFixture(t)
	m.slots = make(chan struct{}, 8)
	m.observationStateRoot = root
	call := func(action string) *httptest.ResponseRecorder {
		t.Helper()
		q.Action = action
		raw, _ := json.Marshal(q)
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest("POST", "/v1/control", bytes.NewReader(raw)))
		return w
	}
	w := call("start")
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	t.Cleanup(func() {
		q.Action = "stop"
		ctx, c := context.WithTimeout(context.Background(), time.Second)
		defer c()
		m.continuous(ctx, q, root)
	})
	before := m.controlRevision
	for _, action := range []string{"status", "read", "status", "read"} {
		w = call(action)
		if w.Code != 200 {
			t.Fatal(action, w.Code, w.Body.String())
		}
		if m.controlRevision != before || m.activeControls != 0 {
			t.Fatalf("read-only %s changed fence: %d -> %d inflight=%d", action, before, m.controlRevision, m.activeControls)
		}
	}
	w = call("stop")
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	if m.controlRevision != before+2 {
		t.Fatal("stop did not retain enter/exit mutation fence")
	}
}

func TestNativeControlReadClassificationFailsClosed(t *testing.T) {
	for _, mode := range []string{"", "continuous", "batch", "unknown"} {
		for _, action := range []string{"identity", "absence", "census", "status", "read", "start", "stop", "release", "cancel", "collect", "capability", "server", "client", "ready", "client_ready", "unknown"} {
			readonly := mode == "continuous" && (action == "status" || action == "read") || mode == "" && (action == "identity" || action == "absence" || action == "census" || action == "status")
			if nativeControlMutation(request{Mode: mode, Action: action}) == readonly {
				t.Fatalf("wrong native write fence for %q %q", mode, action)
			}
		}
	}
}

func TestObservationTokenLockDoesNotMasqueradeAsNativeMutation(t *testing.T) {
	m, proc, state := censusFixture(t)
	release, err := m.acquireTokenMode(context.Background(), "read-only", false)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := m.census(context.Background(), proc, state)
	if err != nil {
		t.Fatal(err)
	}
	var receipt struct {
		Inflight int `json:"inflightJobs"`
	}
	json.Unmarshal([]byte(raw), &receipt)
	if receipt.Inflight != 0 {
		t.Fatal("observation lock became native mutation", raw)
	}
	release()
	release, err = m.acquireToken(context.Background(), "native-write")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	raw, err = m.census(context.Background(), proc, state)
	if err != nil {
		t.Fatal(err)
	}
	json.Unmarshal([]byte(raw), &receipt)
	if receipt.Inflight != 1 {
		t.Fatal("native writer lock omitted from fence", raw)
	}
}
