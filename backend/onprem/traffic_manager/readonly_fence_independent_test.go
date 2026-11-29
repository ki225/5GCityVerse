package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"
)

func independentHTTP(m *manager, ctx context.Context, q request) *httptest.ResponseRecorder {
	raw, _ := json.Marshal(q)
	w := httptest.NewRecorder()
	m.ServeHTTP(w, httptest.NewRequest("POST", "/v1/control", bytes.NewReader(raw)).WithContext(ctx))
	return w
}

func TestIndependentReadLockCannotHideWaitingNativeWriter(t *testing.T) {
	for _, action := range []string{"start", "stop"} {
		t.Run(action, func(t *testing.T) {
			m, q, root := continuousFixture(t)
			_, proc, empty := censusFixture(t)
			m.observationStateRoot = root
			m.slots = make(chan struct{}, 8)
			m.scripts = map[string]string{"offline-pin": "true"}
			reservation, _, err := m.continuousReservation(q)
			if err != nil {
				t.Fatal(err)
			}
			release, err := m.acquireTokenMode(context.Background(), reservation.Token, false)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			q.Action = action
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() { done <- independentHTTP(m, ctx, q) }()
			until := time.Now().Add(time.Second)
			for {
				m.mu.Lock()
				active, writers, revision := m.activeControls, m.nativeLockCount(), m.controlRevision
				m.mu.Unlock()
				if active == 1 && writers == 1 && revision == 1 {
					break
				}
				if time.Now().After(until) {
					t.Fatalf("writer missing: %d %d %d", active, writers, revision)
				}
				time.Sleep(time.Millisecond)
			}
			identity := request{Action: "identity", PodUID: m.uid, ScriptSHA: "offline-pin", Encoded: "-", Timeout: 1}
			if w := independentHTTP(m, context.Background(), identity); w.Code != 200 {
				t.Fatal(w.Code, w.Body.String())
			}
			raw, err := m.census(context.Background(), proc, empty)
			if err != nil {
				t.Fatal(err)
			}
			var receipt struct {
				Inflight int `json:"inflightJobs"`
				Revision int `json:"controlRevision"`
			}
			if err = json.Unmarshal([]byte(raw), &receipt); err != nil {
				t.Fatal(err)
			}
			if receipt.Inflight != 2 || receipt.Revision != 1 {
				t.Fatalf("read concealed writer: %s", raw)
			}
			cancel()
			select {
			case w := <-done:
				if w.Code == 200 {
					t.Fatal("cancelled blocked native writer succeeded")
				}
			case <-time.After(time.Second):
				t.Fatal("writer cancellation did not finish")
			}
			m.mu.Lock()
			active, writers, revision := m.activeControls, m.nativeLockCount(), m.controlRevision
			m.mu.Unlock()
			if active != 0 || writers != 0 || revision != 2 {
				t.Fatalf("writer exit fence: %d %d %d", active, writers, revision)
			}
		})
	}
}

func TestIndependentInvalidReadRequestsFailBeforeFence(t *testing.T) {
	m, q, root := continuousFixture(t)
	m.observationStateRoot = root
	m.slots = make(chan struct{}, 8)
	for _, attack := range []string{"unknown-mode", "unknown-action", "foreign-uid"} {
		t.Run(attack, func(t *testing.T) {
			bad := q
			bad.Action = "read"
			switch attack {
			case "unknown-mode":
				bad.Mode = "unknown"
			case "unknown-action":
				bad.Action = "unknown"
			case "foreign-uid":
				bad.PodUID = "other"
			}
			w := independentHTTP(m, context.Background(), bad)
			if w.Code != 400 {
				t.Fatal(w.Code, w.Body.String())
			}
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.controlRevision != 0 || m.activeControls != 0 || len(m.locks) != 0 {
				t.Fatal("invalid read changed fence or acquired token")
			}
		})
	}
}
