package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// Local probe mechanism, not 3GPP. Older servers ignore it and reply in full.
const compactAckHeader = "X-Cityverse-Cohort-Ack"

type receiverPacket struct {
	Sequence   int     `json:"sequence"`
	ReceivedAt float64 `json:"receivedAt"`
	Duplicates int     `json:"duplicates"`
}
type receiverCohort struct {
	Nonce       string           `json:"cohortId"`
	Count       int              `json:"expectedPackets"`
	OpenedAt    float64          `json:"openedAt"`
	ClosedAt    float64          `json:"closedAt"`
	ClockDomain string           `json:"clockDomain"`
	Packets     []receiverPacket `json:"packets"`
	Source      string           `json:"-"`
	Expires     time.Time        `json:"-"`
}
type echoCohorts struct {
	mu          sync.Mutex
	rows        map[string]*receiverCohort
	clockDomain string
}

func newEchoCohorts() *echoCohorts {
	return &echoCohorts{rows: map[string]*receiverCohort{}, clockDomain: "application-echo-process:" + strconv.FormatInt(time.Now().UnixNano(), 10)}
}

func (s *echoCohorts) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" || (r.URL.Path != "/v1/cohort/open" && r.URL.Path != "/v1/cohort/close") {
		http.Error(w, "not found", 404)
		return
	}
	var q struct {
		Nonce string `json:"cohortId"`
		Count int    `json:"expectedPackets"`
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256))
	d.DisallowUnknownFields()
	if d.Decode(&q) != nil || d.Decode(new(any)) != io.EOF || len(q.Nonce) != 32 || q.Count < 2 || q.Count > 1000 {
		http.Error(w, "invalid cohort", 400)
		return
	}
	if _, err := hex.DecodeString(q.Nonce); err != nil {
		http.Error(w, "invalid cohort", 400)
		return
	}
	source, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		http.Error(w, "source unavailable", 400)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	row := s.rows[q.Nonce]
	if r.URL.Path == "/v1/cohort/open" {
		for id, v := range s.rows {
			if now.After(v.Expires) {
				delete(s.rows, id)
			}
		}
		if row != nil || len(s.rows) >= 64 {
			http.Error(w, "cohort unavailable", 409)
			return
		}
		row = &receiverCohort{Nonce: q.Nonce, Count: q.Count, OpenedAt: wall(now), ClockDomain: s.clockDomain, Source: source, Expires: now.Add(15 * time.Second), Packets: []receiverPacket{}}
		s.rows[q.Nonce] = row
	} else {
		if row == nil || row.Source != source || row.Count != q.Count || now.After(row.Expires) {
			http.Error(w, "cohort unavailable", 409)
			return
		}
		if row.ClosedAt == 0 {
			row.ClosedAt = wall(now)
		}
	}
	ack := *row // Response copy; the stored cohort keeps its packets.
	if r.URL.Path == "/v1/cohort/close" && r.Header.Get(compactAckHeader) == "compact" {
		ack.Packets = []receiverPacket{}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(ack)
}

func (s *echoCohorts) record(nonce []byte, seq int, source string, at time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.rows[hex.EncodeToString(nonce)]
	if row == nil || row.Source != source || seq < 0 || seq >= row.Count || row.ClosedAt != 0 || at.After(row.Expires) {
		return false
	}
	for i, p := range row.Packets {
		if p.Sequence == seq {
			row.Packets[i].Duplicates++
			return true
		}
	}
	row.Packets = append(row.Packets, receiverPacket{Sequence: seq, ReceivedAt: wall(at)})
	return true
}

func readApplicationCohort(ctx context.Context, target *net.UDPAddr, source net.IP, device string, nonce []byte, count int, close, compact bool) (receiverCohort, error) {
	var result receiverCohort
	dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: source}}
	if device != "" {
		dialer.Control = func(network, address string, raw syscall.RawConn) error {
			var bindErr error
			if err := raw.Control(func(fd uintptr) {
				bindErr = syscall.SetsockoptString(int(fd), syscall.SOL_SOCKET, syscall.SO_BINDTODEVICE, device)
			}); err != nil {
				return err
			}
			return bindErr
		}
	}
	headerTimeout := time.Second
	// A compact ACK may use the caller's remaining time for TCP retransmission;
	// ctx still cancels the request, and without a deadline the 1s bound stays.
	if deadline, ok := ctx.Deadline(); compact && ok {
		headerTimeout = time.Until(deadline)
	}
	transport := &http.Transport{DialContext: dialer.DialContext, DisableKeepAlives: true, ResponseHeaderTimeout: headerTimeout}
	defer transport.CloseIdleConnections()
	client := http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("cohort redirect forbidden") }}
	path := "/v1/cohort/open"
	if close {
		path = "/v1/cohort/close"
	}
	body, _ := json.Marshal(map[string]any{"cohortId": hex.EncodeToString(nonce), "expectedPackets": count})
	req, err := http.NewRequestWithContext(ctx, "POST", "http://"+target.String()+path, bytes.NewReader(body))
	if err != nil {
		return result, err
	}
	if compact {
		req.Header.Set(compactAckHeader, "compact")
	}
	response, err := client.Do(req)
	if err != nil {
		return result, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 262145))
	if err != nil || len(data) > 262144 || response.StatusCode != 200 {
		return result, errors.New("application receiver cohort unavailable")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&result) != nil || decoder.Decode(new(any)) != io.EOF || result.Nonce != hex.EncodeToString(nonce) || result.Count != count || result.ClockDomain == "" || result.OpenedAt <= 0 || (close && result.ClosedAt < result.OpenedAt) {
		return result, errors.New("application receiver cohort invalid")
	}
	seen := map[int]bool{}
	for _, p := range result.Packets {
		if p.Sequence < 0 || p.Sequence >= count || seen[p.Sequence] || p.Duplicates < 0 || p.ReceivedAt < result.OpenedAt || (close && p.ReceivedAt > result.ClosedAt) {
			return result, errors.New("application receiver packet cohort invalid")
		}
		seen[p.Sequence] = true
	}
	return result, nil
}
