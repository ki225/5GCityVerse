package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func applicationEchoFixture(t *testing.T, altered bool) (*net.UDPAddr, context.CancelFunc) {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: listener.Addr().(*net.TCPAddr).Port}
	conn, err := net.ListenUDP("udp4", target)
	if err != nil {
		listener.Close()
		t.Fatal(err)
	}
	cohorts := newEchoCohorts()
	server := &http.Server{Handler: cohorts, ReadHeaderTimeout: time.Second}
	go server.Serve(listener)
	ctx, cancel := context.WithCancel(context.Background())
	stop := func() { cancel(); conn.Close(); server.Close() }
	t.Cleanup(stop)
	if !altered {
		go serveApplicationEcho(ctx, conn, cohorts)
		return target, stop
	}
	go func() {
		for {
			packet := make([]byte, 28)
			n, peer, err := conn.ReadFromUDP(packet)
			if err != nil {
				return
			}
			if n != 28 {
				continue
			}
			seq := int(binary.BigEndian.Uint32(packet[24:28]))
			if seq == 3 {
				continue
			} // Real forward-path loss: absent at receiver.
			if !cohorts.record(packet[8:24], seq, peer.IP.String(), time.Now()) {
				continue
			}
			if seq == 0 {
				go func() { time.Sleep(80 * time.Millisecond); conn.WriteToUDP(packet, peer) }()
				continue
			}
			conn.WriteToUDP(packet, peer)
			if seq == 2 {
				conn.WriteToUDP(packet, peer)
			}
		}
	}()
	return target, stop
}

func TestApplicationProbeRealEchoAndClosedReceiverCohort(t *testing.T) {
	target, _ := applicationEchoFixture(t, false)
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	p := applicationProbeProfile{Port: target.Port, Count: 4, IntervalMS: 10, ResponseTimeoutMS: 100, LateGraceMS: 20}
	r, err := runApplicationProbe(ctx, conn, target, p, "")
	if err != nil {
		t.Fatal(err)
	}
	if r.Sent != 4 || r.Lost != 0 || r.ReceivedUnique != 4 || r.RTT == nil || len(r.Samples) != 4 || r.Receiver == nil || len(r.Receiver.Packets) != 4 || *r.ForwardLossRatio != 0 {
		t.Fatalf("bad observation: %+v", r)
	}
	if r.RTT["min"] > r.RTT["p50"] || r.RTT["p95"] > r.RTT["p99"] || r.RTT["p99"] > r.RTT["max"] {
		t.Fatal(r.RTT)
	}
	if os.Getenv("CITYVERSE_TEST_APPLICATION_RECEIPT") == "1" {
		r.Process = continuousProcess{PID: 123, Start: "456", Boot: "test-boot", Group: "123"}
		r.SenderClockDomain = "traffic-manager-process:" + digest([]byte("test-boot::123:456"))
		r.ReservationDigest = os.Getenv("CITYVERSE_TEST_RESERVATION_DIGEST")
		b, _ := json.Marshal(r)
		fmt.Println("APP_PROBE_JSON:" + string(b))
	}
}

func TestApplicationProbeDistinguishesReplyLossLateDuplicatesReordering(t *testing.T) {
	target, _ := applicationEchoFixture(t, true)
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	p := applicationProbeProfile{Port: target.Port, Count: 4, IntervalMS: 10, ResponseTimeoutMS: 40, LateGraceMS: 80}
	r, err := runApplicationProbe(ctx, conn, target, p, "")
	if err != nil {
		t.Fatal(err)
	}
	if r.ReceivedUnique != 3 || r.ReceivedOnTime != 2 || r.Lost != 2 || r.Late != 1 || r.Duplicates != 1 || r.OutOfOrder != 1 || r.LossRatio != .5 || *r.ForwardLossRatio != .25 {
		t.Fatalf("bad packet accounting: %+v", r)
	}
	if len(r.Receiver.Packets) != 3 {
		t.Fatal("reply loss falsely counted as forward loss", r.Receiver)
	}
}

func TestApplicationProbeCohortDeadlineAndDuplicateSemantics(t *testing.T) {
	at := time.Now()
	p := applicationProbeProfile{Port: 5203, Count: 3, IntervalMS: 10, ResponseTimeoutMS: 100, LateGraceMS: 50}
	sent := []time.Time{at, at.Add(10 * time.Millisecond), at.Add(20 * time.Millisecond)}
	closed := at.Add(170 * time.Millisecond)
	r := summarizeApplicationProbe(sent, []probeArrival{{1, at.Add(30 * time.Millisecond)}, {0, at.Add(100 * time.Millisecond)}, {0, at.Add(110 * time.Millisecond)}, {2, at.Add(121 * time.Millisecond)}, {2, closed.Add(time.Millisecond)}}, p, closed)
	if r.Lost != 1 || r.Late != 1 || r.Duplicates != 1 || r.OutOfOrder != 1 || r.ReceivedUnique != 3 {
		t.Fatalf("bad boundary accounting: %+v", r)
	}
	if r.RTT["max"] != 100 {
		t.Fatal("exact deadline must be accepted", r.RTT)
	}
	r = summarizeApplicationProbe(sent, nil, p, closed)
	if r.RTT != nil || r.LossRatio != 1 {
		t.Fatal("no echo cannot yield zero RTT", r)
	}
}

func TestApplicationProbeProfileAndCancellationBounds(t *testing.T) {
	if (applicationProbeProfile{Port: 5203, Count: 1001, IntervalMS: 10, ResponseTimeoutMS: 100}).validate(10) == nil {
		t.Fatal("unbounded count accepted")
	}
	target, _ := applicationEchoFixture(t, false)
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := runApplicationProbe(ctx, conn, target, applicationProbeProfile{Port: target.Port, Count: 4, IntervalMS: 10, ResponseTimeoutMS: 100}, ""); err == nil {
		t.Fatal("cancelled probe reported observed")
	}
}

func TestApplicationProbeTwoCohorts(t *testing.T) {
	target, _ := applicationEchoFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	p := applicationProbeProfile{Port: target.Port, Count: 4, IntervalMS: 10, ResponseTimeoutMS: 100, LateGraceMS: 20}
	results := []applicationProbeResult{}
	for i := 0; i < 2; i++ {
		conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		r, err := runApplicationProbe(ctx, conn, target, p, "")
		if err != nil {
			t.Fatal(err)
		}
		r.Process = continuousProcess{PID: 123, Start: "456", Boot: "test-boot", Group: "123"}
		r.SenderClockDomain = "traffic-manager-process:" + digest([]byte("test-boot::123:456"))
		r.ReservationDigest = os.Getenv("CITYVERSE_TEST_RESERVATION_DIGEST")
		results = append(results, r)
		if i == 0 {
			time.Sleep(40 * time.Millisecond)
		}
	}
	if results[0].Receiver.ClockDomain != results[1].Receiver.ClockDomain || results[1].WindowStart <= results[0].ReceiveDeadline {
		t.Fatal("cohort clock or unsent gap lost")
	}
	if os.Getenv("CITYVERSE_TEST_APPLICATION_RECEIPT") == "1" {
		b, _ := json.Marshal(results)
		fmt.Println("APP_PROBE_SERIES_JSON:" + string(b))
	}
}

func TestApplicationProbeFullSizeCohortStaysWithinBounds(t *testing.T) {
	target, _ := applicationEchoFixture(t, false)
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	p := applicationProbeProfile{Port: target.Port, Count: 1000, IntervalMS: 5, ResponseTimeoutMS: 200, LateGraceMS: 100}
	r, err := runApplicationProbe(ctx, conn, target, p, "")
	if err != nil {
		t.Fatal(err)
	}
	if r.Sent != 1000 || r.ReceivedUnique+r.Lost-r.Late != 1000 || r.Receiver == nil || len(r.Receiver.Packets) == 0 {
		t.Fatalf("full-size cohort not observed: sent=%d unique=%d lost=%d", r.Sent, r.ReceivedUnique, r.Lost)
	}
}

func TestApplicationProbeRequiresAndEchoesBinding(t *testing.T) {
	m, q, _ := continuousFixture(t)
	profile := applicationProbeProfile{Port: 5301, Count: 4, IntervalMS: 10, ResponseTimeoutMS: 100}
	q.Action, q.Probe = "probe", &profile
	if _, _, err := m.continuousReservation(q); err == nil {
		t.Fatal("probe without binding accepted")
	}
	q.ProbeBinding = "ABC"
	if _, _, err := m.continuousReservation(q); err == nil {
		t.Fatal("malformed binding accepted")
	}
	q.ProbeBinding = strings.Repeat("ab", 32)
	if _, _, err := m.continuousReservation(q); err != nil {
		t.Fatal(err)
	}
	status := q
	status.Action, status.Probe = "status", nil
	if _, _, err := m.validate(status); err == nil {
		t.Fatal("binding accepted outside a probe request")
	}
	encoded, _ := json.Marshal(applicationProbeResult{ProbeBinding: q.ProbeBinding})
	var echoed map[string]any
	json.Unmarshal(encoded, &echoed)
	if echoed["probeBinding"] != q.ProbeBinding {
		t.Fatal("binding not carried in the probe result")
	}
}

// Full control path: HTTP /v1/control -> continuousReservation -> running workload -> probe JSON.
// The manager only binds probes to uesimtun* devices; the test re-runs itself in an
// unprivileged network namespace whose loopback is renamed uesimtun0.
func TestApplicationProbeHTTPResultEchoesRequestBinding(t *testing.T) {
	if _, err := net.InterfaceByName("uesimtun0"); err != nil {
		if os.Getenv("CITYVERSE_PROBE_NETNS") == "1" {
			t.Fatal("namespace loopback rename failed")
		}
		unshare, e1 := exec.LookPath("unshare")
		_, e2 := exec.LookPath("ip")
		if e1 != nil || e2 != nil {
			t.Skip("unshare/ip unavailable: cannot provide a uesimtun0 device")
		}
		self, _ := os.Executable()
		cmd := exec.Command(unshare, "-rn", "sh", "-c", `ip link set lo name uesimtun0 && ip link set uesimtun0 up && exec "$0" -test.run '^TestApplicationProbeHTTPResultEchoesRequestBinding$' -test.count=1 -test.v`, self)
		cmd.Env = append(os.Environ(), "CITYVERSE_PROBE_NETNS=1")
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), "--- PASS: TestApplicationProbeHTTPResultEchoesRequestBinding") {
			t.Fatalf("namespaced probe run failed: %v %s", err, out)
		}
		return
	}
	m, q, root := continuousFixture(t)
	m.observationStateRoot, m.slots = root, make(chan struct{}, 8)
	m.interfaceAddresses = func(name string) ([]string, error) {
		if name != "uesimtun0" {
			return nil, fmt.Errorf("interface unavailable")
		}
		return []string{"127.0.0.1"}, nil
	}
	if _, err := m.continuous(context.Background(), q, root); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop := q
		stop.Action = "stop"
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		m.continuous(ctx, stop, root)
	})
	target, _ := applicationEchoFixture(t, false)
	probe := q
	probe.Action, probe.Timeout = "probe", 5
	probe.Probe = &applicationProbeProfile{Port: target.Port, Count: 4, IntervalMS: 10, ResponseTimeoutMS: 100, LateGraceMS: 20}
	probe.ProbeBinding = strings.Repeat("cd", 32)
	body, _ := json.Marshal(probe)
	w := httptest.NewRecorder()
	m.ServeHTTP(w, httptest.NewRequest("POST", "/v1/control", bytes.NewReader(body)))
	if w.Code != 200 {
		t.Fatalf("probe rejected: %d %s", w.Code, w.Body.String())
	}
	var result map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result["probeBinding"] != probe.ProbeBinding || result["sent"] != float64(4) {
		t.Fatalf("probe result does not echo the request binding: %v", result["probeBinding"])
	}
}
