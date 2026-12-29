package main

// An application-layer UDP echo measurement, separate from the iperf workload.
// Every sequence sent in the window belongs to exactly one cohort. A response
// after its per-request deadline stays lost for this cohort, even if it arrives
// during the explicit late-observation grace. Duplicate replies never improve
// delivery. RTT uses monotonic time in the sending process, not peer clocks.
import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"
)

const applicationProbeDefinition = "udp-application-echo-roundtrip-v1"

var echoMagic = []byte("CVAPP001")

type applicationProbeProfile struct {
	Port              int `json:"port"`
	Count             int `json:"count"`
	IntervalMS        int `json:"intervalMs"`
	ResponseTimeoutMS int `json:"responseTimeoutMs"`
	LateGraceMS       int `json:"lateGraceMs"`
	// Local probe mechanism (not 3GPP): RTT-only caller, never set from JSON.
	// Ask close to omit receiver packets; the result then makes no forward claim.
	compactClose bool
}

func (p applicationProbeProfile) validate(budget float64) error {
	if p.Port < 1 || p.Port > 65535 || p.Count < 2 || p.Count > 1000 || p.IntervalMS < 5 || p.IntervalMS > 200 || p.ResponseTimeoutMS < 10 || p.ResponseTimeoutMS > 1000 || p.LateGraceMS < 0 || p.LateGraceMS > 1000 || float64((p.Count-1)*p.IntervalMS+p.ResponseTimeoutMS+p.LateGraceMS)/1000 >= budget {
		return errors.New("application probe bounds invalid")
	}
	return nil
}

type probeArrival struct {
	sequence int
	at       time.Time
}
type applicationProbeResult struct {
	Schema            string                  `json:"schemaVersion"`
	Definition        string                  `json:"measurementDefinitionRef"`
	Source            string                  `json:"source"`
	Status            string                  `json:"status"`
	WindowStart       float64                 `json:"windowStart"`
	WindowEnd         float64                 `json:"windowEnd"`
	ReceiveDeadline   float64                 `json:"receiveDeadline"`
	ObservedAt        float64                 `json:"observedAt"`
	Sent              int                     `json:"sent"`
	ReceivedUnique    int                     `json:"receivedUnique"`
	ReceivedOnTime    int                     `json:"receivedOnTime"`
	Lost              int                     `json:"lost"`
	Duplicates        int                     `json:"duplicates"`
	OutOfOrder        int                     `json:"outOfOrder"`
	Late              int                     `json:"late"`
	Unseen            int                     `json:"unseen"`
	RTT               map[string]float64      `json:"rttMs"`
	LossRatio         float64                 `json:"lossRatio"`
	Profile           applicationProbeProfile `json:"profile"`
	ReservationDigest string                  `json:"reservationDigest"`
	ProbeBinding      string                  `json:"probeBinding"`
	Process           continuousProcess       `json:"process"`
	Samples           []map[string]any        `json:"samples"`
	Receiver          *receiverCohort         `json:"receiverCohort,omitempty"`
	ForwardDefinition string                  `json:"forwardMeasurementDefinitionRef,omitempty"`
	ForwardLossRatio  *float64                `json:"forwardLossRatio,omitempty"`
	ClosedCohort      bool                    `json:"closedCohort"`
	SenderClockDomain string                  `json:"senderClockDomain"`
}

func wall(t time.Time) float64 { return float64(t.UnixNano()) / 1e9 }

func summarizeApplicationProbe(sent []time.Time, arrivals []probeArrival, p applicationProbeProfile, closeAt time.Time) applicationProbeResult {
	r := applicationProbeResult{Schema: "cityverse.application-probe/v1", Definition: applicationProbeDefinition,
		Source: "native-udp-application-echo", Status: "observed", Sent: len(sent), Profile: p,
		WindowStart: wall(sent[0]), WindowEnd: wall(sent[len(sent)-1]), ReceiveDeadline: wall(closeAt), ObservedAt: wall(time.Now())}
	seen := make(map[int]bool)
	firstReplies := make(map[int]time.Time)
	highest := -1
	rtts := []float64{}
	for _, a := range arrivals {
		if a.sequence < 0 || a.sequence >= len(sent) || a.at.Before(sent[a.sequence]) || a.at.After(closeAt) {
			continue
		}
		if seen[a.sequence] {
			r.Duplicates++
			continue
		}
		seen[a.sequence] = true
		firstReplies[a.sequence] = a.at
		r.ReceivedUnique++
		if a.sequence < highest {
			r.OutOfOrder++
		} else {
			highest = a.sequence
		}
		if a.at.Sub(sent[a.sequence]) > time.Duration(p.ResponseTimeoutMS)*time.Millisecond {
			r.Late++
			continue
		}
		r.ReceivedOnTime++
		rtts = append(rtts, float64(a.at.Sub(sent[a.sequence]))/float64(time.Millisecond))
	}
	// Deadline loss splits into Late (first reply seen before close) and Unseen (none seen).
	r.Unseen = r.Sent - r.ReceivedUnique
	r.Lost = r.Sent - r.ReceivedOnTime
	r.LossRatio = float64(r.Lost) / float64(r.Sent)
	for seq, at := range sent {
		sample := map[string]any{"sequence": seq, "sentAt": wall(at), "responseDeadline": wall(at.Add(time.Duration(p.ResponseTimeoutMS) * time.Millisecond)), "repliedAt": nil, "late": false}
		if reply, ok := firstReplies[seq]; ok {
			sample["repliedAt"] = wall(reply)
			sample["late"] = reply.Sub(at) > time.Duration(p.ResponseTimeoutMS)*time.Millisecond
		}
		r.Samples = append(r.Samples, sample)
	}
	if len(rtts) != 0 {
		sort.Float64s(rtts)
		sum := 0.0
		for _, v := range rtts {
			sum += v
		}
		// Nearest-rank percentiles, including for small probe cohorts.
		percentile := func(n int) float64 { return rtts[(n*len(rtts)+99)/100-1] }
		r.RTT = map[string]float64{"mean": sum / float64(len(rtts)), "p50": percentile(50), "p95": percentile(95), "p99": percentile(99), "min": rtts[0], "max": rtts[len(rtts)-1]}
	}
	return r
}

func runApplicationProbe(ctx context.Context, conn *net.UDPConn, target *net.UDPAddr, p applicationProbeProfile, device string) (applicationProbeResult, error) {
	var empty applicationProbeResult
	if err := p.validate(10); err != nil {
		return empty, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return empty, err
	}
	opened, err := readApplicationCohort(ctx, target, conn.LocalAddr().(*net.UDPAddr).IP, device, nonce, p.Count, false, false)
	if err != nil {
		return empty, err
	}
	first := time.Now()
	// The receiver runs while requests are sent. An absolute bound is replaced
	// with the actual last-send deadline once the send cohort has closed.
	conn.SetReadDeadline(first.Add(time.Duration((p.Count-1)*p.IntervalMS+p.ResponseTimeoutMS+p.LateGraceMS+100) * time.Millisecond))
	type received struct {
		events []probeArrival
		err    error
	}
	done := make(chan received, 1)
	go func() {
		events := []probeArrival{}
		// Bounds scale with the cohort: every request may be answered once plus duplicates.
		for reads := 0; reads < 4*p.Count+64; reads++ {
			packet := make([]byte, 29)
			n, peer, err := conn.ReadFromUDP(packet)
			at := time.Now()
			if err != nil {
				if e, ok := err.(net.Error); ok && e.Timeout() {
					done <- received{events: events}
					return
				}
				done <- received{err: err}
				return
			}
			if n != 28 || !peer.IP.Equal(target.IP) || peer.Port != target.Port || !bytes.Equal(packet[:8], echoMagic) || !bytes.Equal(packet[8:24], nonce) {
				continue
			}
			seq := int(binary.BigEndian.Uint32(packet[24:28]))
			if seq >= p.Count {
				continue
			}
			events = append(events, probeArrival{seq, at})
			if len(events) > 2*p.Count+16 {
				done <- received{err: errors.New("application probe response bound exceeded")}
				return
			}
		}
		done <- received{err: errors.New("application probe receive bound exceeded")}
	}()
	sent := make([]time.Time, 0, p.Count)
	for i := 0; i < p.Count; i++ {
		if i > 0 {
			timer := time.NewTimer(time.Until(first.Add(time.Duration(i*p.IntervalMS) * time.Millisecond)))
			select {
			case <-ctx.Done():
				timer.Stop()
				return empty, ctx.Err()
			case <-timer.C:
			}
		}
		packet := append(append([]byte{}, echoMagic...), nonce...)
		packet = binary.BigEndian.AppendUint32(packet, uint32(i))
		at := time.Now()
		if _, err := conn.WriteToUDP(packet, target); err != nil {
			return empty, err
		}
		sent = append(sent, at)
	}
	closeAt := sent[len(sent)-1].Add(time.Duration(p.ResponseTimeoutMS+p.LateGraceMS) * time.Millisecond)
	conn.SetReadDeadline(closeAt)
	got := <-done
	if got.err != nil || ctx.Err() != nil {
		if got.err != nil {
			return empty, got.err
		}
		return empty, ctx.Err()
	}
	result := summarizeApplicationProbe(sent, got.events, p, closeAt)
	receiver, err := readApplicationCohort(ctx, target, conn.LocalAddr().(*net.UDPAddr).IP, device, nonce, p.Count, true, p.compactClose)
	if err != nil {
		return empty, err
	}
	if p.compactClose {
		// An older server may still send full evidence; either way none is claimed here.
		if receiver.OpenedAt != opened.OpenedAt || receiver.ClockDomain != opened.ClockDomain {
			return empty, errors.New("application receiver cohort changed")
		}
		result.ObservedAt = wall(time.Now())
		return result, nil
	}
	result.Receiver = &receiver
	result.ClosedCohort = true
	result.ForwardDefinition = "udp-application-echo-forward-closed-cohort-v1"
	loss := float64(p.Count-len(receiver.Packets)) / float64(p.Count)
	result.ForwardLossRatio = &loss
	result.ObservedAt = wall(time.Now())
	return result, nil
}

func (m *manager) applicationProbe(ctx context.Context, r continuousReservation, p applicationProbeProfile) (applicationProbeResult, error) {
	j := r.Jobs[0]
	addresses := m.interfaceAddresses
	if addresses == nil {
		addresses = nativeInterfaceAddresses
	}
	ips, err := addresses(j.Tun)
	found := false
	for _, ip := range ips {
		if ip == j.UEIP {
			found = true
		}
	}
	if err != nil || !found {
		return applicationProbeResult{}, errors.New("application probe UE interface changed")
	}
	lc := net.ListenConfig{Control: func(network, address string, raw syscall.RawConn) error {
		var bindErr error
		if err := raw.Control(func(fd uintptr) {
			bindErr = syscall.SetsockoptString(int(fd), syscall.SOL_SOCKET, syscall.SO_BINDTODEVICE, j.Tun)
		}); err != nil {
			return err
		}
		return bindErr
	}}
	packet, err := lc.ListenPacket(ctx, "udp4", net.JoinHostPort(j.UEIP, "0"))
	if err != nil {
		return applicationProbeResult{}, err
	}
	return runApplicationProbe(ctx, packet.(*net.UDPConn), &net.UDPAddr{IP: net.ParseIP(j.Endpoint), Port: p.Port}, p, j.Tun)
}

func serveApplicationEcho(ctx context.Context, conn *net.UDPConn, cohorts *echoCohorts) error {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	for {
		packet := make([]byte, 29)
		n, peer, err := conn.ReadFromUDP(packet)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if n == 28 && bytes.Equal(packet[:8], echoMagic) && cohorts.record(packet[8:24], int(binary.BigEndian.Uint32(packet[24:28])), peer.IP.String(), time.Now()) {
			if _, err := conn.WriteToUDP(packet[:n], peer); err != nil {
				return err
			}
		}
	}
}

// Check the commissioned iperf listeners without connecting to their control sockets.
func receiverListenersReady(ports []string) bool {
	if len(ports) != 2 || ports[0] == ports[1] {
		return false
	}
	seen := [2]bool{}
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		for _, line := range strings.Split(string(raw), "\n") {
			fields := strings.Fields(line)
			if len(fields) > 3 && fields[3] == "0A" {
				for i, port := range ports {
					if len(port) == 4 && strings.HasSuffix(fields[1], ":"+port) {
						seen[i] = true
					}
				}
			}
		}
	}
	return seen[0] && seen[1]
}

func checkApplicationEcho(parent context.Context, target *net.UDPAddr) error {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, time.Second)
	defer cancel()
	p := applicationProbeProfile{Port: target.Port, Count: 2, IntervalMS: 10, ResponseTimeoutMS: 100, LateGraceMS: 0}
	r, err := runApplicationProbe(ctx, conn, target, p, "")
	if err != nil {
		return err
	}
	if r.Lost != 0 {
		return errors.New("application echo readiness failed")
	}
	return nil
}

func applicationEchoMain(mode, address string) error {
	target, err := net.ResolveUDPAddr("udp4", address)
	if err != nil || target.Port < 1 || target.Port > 65535 {
		return errors.New("application echo address invalid")
	}
	if mode == "--application-echo-check" {
		return checkApplicationEcho(context.Background(), target)
	}
	conn, err := net.ListenUDP("udp4", target)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cohorts := newEchoCohorts()
	listener, err := net.Listen("tcp4", target.String())
	if err != nil {
		conn.Close()
		return err
	}
	// Reuse the echo listener for kubelet readiness. The probe never dials an iperf listener.
	ports := strings.Fields(os.Getenv("CITYVERSE_ECHO_TCP_PORTS"))
	check := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: target.Port}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/readyz" {
			cohorts.ServeHTTP(w, r)
			return
		}
		if !receiverListenersReady(ports) || checkApplicationEcho(r.Context(), check) != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second, MaxHeaderBytes: 1024}
	go func() { <-ctx.Done(); server.Close() }()
	go server.Serve(listener)
	return serveApplicationEcho(ctx, conn, cohorts)
}

func roundProbe(args []string) error {
	var profile applicationProbeProfile
	if err := json.Unmarshal([]byte(args[3]), &profile); err != nil {
		return err
	}
	profile.compactClose = true // This CLI emits only UDP round-trip figures.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	binding := continuousBinding{Tun: args[0], UEIP: args[1], Endpoint: args[2]}
	r, err := (&manager{}).applicationProbe(ctx, continuousReservation{Jobs: []continuousBinding{binding}}, profile)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]interface{}{
		"windowStart": r.WindowStart, "windowEnd": r.WindowEnd, "rttMs": r.RTT,
		"lossRatio": r.LossRatio, "sent": r.Sent, "received": r.ReceivedOnTime,
		"late": r.Late, "unseen": r.Unseen,
	})
}
