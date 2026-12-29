// A persistent, fixed-command control plane for existing detached iperf workers.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// These files are exported from the immutable Python command builder at build.
//
//go:embed scripts/legacy.sh scripts/tuned.sh scripts/tuned-capability.sh scripts/batch.sh scripts/batch-shard.sh
var scripts embed.FS

const maxBody = 100 * 1024

var tokenPattern = regexp.MustCompile(`^[a-f0-9]{32}$`)
var probeBindingPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)
var actions = map[string]bool{"identity": true, "absence": true, "census": true, "capability": true, "start": true,
	"status": true, "release": true, "collect": true, "cancel": true}

type request struct {
	Mode      string                   `json:"mode,omitempty"`
	Token     string                   `json:"token,omitempty"`
	Action    string                   `json:"action"`
	Encoded   string                   `json:"encoded"`
	Epoch     int64                    `json:"epoch"`
	ScriptSHA string                   `json:"scriptSha256"`
	Timeout   float64                  `json:"timeout"`
	PodUID    string                   `json:"podUid"`
	Probe     *applicationProbeProfile `json:"probe,omitempty"`
	// Round identity of the caller, echoed unchanged in the probe result.
	ProbeBinding string `json:"probeBinding,omitempty"`
}
type role struct {
	ContainerID  string `json:"containerID,omitempty"`
	RestartCount int    `json:"restartCount,omitempty"`
	Role         string `json:"role"`
	Pod          string `json:"pod"`
	Namespace    string `json:"namespace"`
	UID          string `json:"podUid"`
	Boot         string `json:"bootId"`
	Netns        string `json:"netns"`
}
type reservation struct {
	Token         string `json:"token"`
	Schema        string `json:"schemaVersion"`
	SelectedRole  string `json:"selectedRole"`
	SelectedUID   string `json:"selectedPodUid"`
	SelectedBoot  string `json:"selectedBootId"`
	SelectedNetns string `json:"selectedNetns"`
	Roles         []role `json:"roles"`
}
type tokenLock struct {
	mutex   sync.Mutex
	refs    int // Active holder plus all registered waiters, protected by manager.mu.
	writers int // Native mutations, excluding observation/stream persistence.
}
type manager struct {
	uid, pod, namespace, boot, netns      string
	scripts                               map[string]string
	batchScripts                          map[string]bool
	legacySHA, tunedSHA, capabilityScript string
	mu                                    sync.Mutex
	locks                                 map[string]*tokenLock
	children                              map[int]bool
	controlRevision                       uint64
	activeControls                        int
	slots                                 chan struct{}
	longSlots                             chan struct{}
	// Empty/nil in production; in-package offline tests supply isolated native
	// filesystem/network boundaries, never an external runtime configuration.
	observationProcRoot, observationStateRoot string
	interfaceAddresses                        func(string) ([]string, error)
}

func read(path string, maximum int) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > int64(maximum) {
		return nil, errors.New("state unavailable")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, int64(maximum)+1))
	if len(b) > maximum {
		return nil, errors.New("state oversized")
	}
	return b, err
}
func digest(b []byte) string { v := sha256.Sum256(b); return hex.EncodeToString(v[:]) }

func newManager(uid, pod, namespace string) (*manager, error) {
	if uid == "" || pod == "" || namespace == "" {
		return nil, errors.New("configuration missing")
	}
	b, err := read("/proc/sys/kernel/random/boot_id", 64)
	if err != nil {
		return nil, err
	}
	netns, err := os.Readlink("/proc/self/ns/net")
	if err != nil {
		return nil, err
	}
	m := &manager{uid: uid, pod: pod, namespace: namespace,
		boot: strings.TrimSpace(string(b)), netns: netns, scripts: map[string]string{},
		locks: map[string]*tokenLock{}, children: map[int]bool{}, slots: make(chan struct{}, 8),
		batchScripts: map[string]bool{}, longSlots: make(chan struct{}, 16)}
	for _, name := range []string{"legacy", "tuned", "batch", "batch-shard"} {
		b, err := scripts.ReadFile("scripts/" + name + ".sh")
		if err != nil {
			return nil, err
		}
		sha := digest(b)
		m.scripts[sha] = string(b)
		switch name {
		case "legacy":
			m.legacySHA = sha
		case "tuned":
			m.tunedSHA = sha
		default:
			m.batchScripts[sha] = true
		}
	}
	probe, err := scripts.ReadFile("scripts/tuned-capability.sh")
	if err != nil {
		return nil, err
	}
	m.capabilityScript = string(probe)
	return m, nil
}

// Detached reservations persist their schema. Resolve it to the exact digest
// of the named worker embedded in this build for control, census and shutdown.
func (m *manager) detachedWorkerSHA(schema string) string {
	switch schema {
	case "cityverse.detached-shard/v1":
		return m.legacySHA
	case "cityverse.detached-shard/v2":
		return m.tunedSHA
	default:
		return ""
	}
}

func (m *manager) validate(q request) (reservation, []byte, error) {
	var r reservation
	if (q.Probe != nil || q.ProbeBinding != "") && (q.Mode != "continuous" || q.Action != "probe") {
		return r, nil, errors.New("unexpected application probe profile")
	}
	if q.Mode == "continuous" {
		_, b, err := m.continuousReservation(q)
		return r, b, err
	}
	if q.Mode == "batch" {
		valid := q.Action == "server" || q.Action == "client" || q.Action == "ready" || q.Action == "client_ready" || q.Action == "release" || q.Action == "cancel" || q.Action == "status"
		_, err := base64.StdEncoding.Strict().DecodeString(q.Encoded)
		if !valid || !m.batchScripts[q.ScriptSHA] || q.PodUID != m.uid || !tokenPattern.MatchString(q.Token) || q.Epoch < 0 || q.Timeout <= 0 || q.Timeout > 52 || err != nil {
			return r, nil, errors.New("invalid batch request")
		}
		return r, nil, nil
	}
	if q.Mode != "" || q.Token != "" || m.batchScripts[q.ScriptSHA] {
		return r, nil, errors.New("invalid mode")
	}
	if !actions[q.Action] || q.PodUID != m.uid || q.Timeout <= 0 || q.Timeout > 10 ||
		m.scripts[q.ScriptSHA] == "" || q.Epoch < 0 || (q.Action == "release") != (q.Epoch > 0) {
		return r, nil, errors.New("invalid request")
	}
	if q.Action == "identity" || q.Action == "absence" || q.Action == "census" {
		if q.Encoded != "-" || q.Epoch != 0 {
			return r, nil, errors.New("invalid identity")
		}
		return r, nil, nil
	}
	b, err := base64.StdEncoding.Strict().DecodeString(q.Encoded)
	if err != nil || len(b) > 65536 || json.Unmarshal(b, &r) != nil || !tokenPattern.MatchString(r.Token) ||
		r.SelectedUID != m.uid || r.SelectedBoot != m.boot || r.SelectedNetns != m.netns ||
		(r.SelectedRole != "server" && r.SelectedRole != "client") {
		return r, nil, errors.New("invalid reservation")
	}
	n := 0
	for _, v := range r.Roles {
		if v.UID == m.uid && v.Role == r.SelectedRole {
			if v.Pod != m.pod || v.Namespace != m.namespace || v.Boot != m.boot || v.Netns != m.netns {
				return r, nil, errors.New("foreign reservation")
			}
			n++
		}
	}
	if n != 1 {
		return r, nil, errors.New("ambiguous reservation")
	}
	sha := m.detachedWorkerSHA(r.Schema)
	if sha == "" {
		return r, nil, errors.New("unknown schema")
	}
	if sha != q.ScriptSHA {
		return r, nil, errors.New("script version mismatch")
	}
	return r, b, nil
}

// Continuous jobs use the same manager and native census as finite jobs. The
// immutable reservation is committed before exec; an incomplete directory is
// an unknown dispatch, never permission to try start again.
type continuousBinding struct {
	Key         string `json:"key"`
	Endpoint    string `json:"endpoint"`
	Port        int    `json:"port"`
	UEIP        string `json:"ueIp"`
	Tun         string `json:"tun"`
	Direction   string `json:"direction"`
	OfferedKbps int    `json:"offeredKbps"`
	UEPod       string `json:"uePod"`
	UEUID       string `json:"ueUid"`
	ReceiverPod string `json:"receiverPod"`
	ReceiverUID string `json:"receiverUid"`
}
type continuousReservation struct {
	reservation
	RoundID    string              `json:"roundId"`
	Generation int                 `json:"generation"`
	Interval   int                 `json:"intervalSeconds"`
	Jobs       []continuousBinding `json:"jobs"`
}
type continuousProcess struct {
	PID   int    `json:"pid"`
	Start string `json:"starttime"`
	Boot  string `json:"boot_id"`
	Group string `json:"processGroup"`
}
type continuousState struct {
	State       string            `json:"state"`
	Process     continuousProcess `json:"process"`
	Cursor      int64             `json:"cursor"`
	First       int64             `json:"first"`
	StreamError bool              `json:"streamError"`
}

func (m *manager) continuousReservation(q request) (continuousReservation, []byte, error) {
	var r continuousReservation
	b, err := base64.StdEncoding.Strict().DecodeString(q.Encoded)
	if err != nil || len(b) > 65536 {
		return r, nil, errors.New("invalid continuous encoding")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(&r) != nil || d.Decode(new(any)) != io.EOF || q.Mode != "continuous" || q.Token != "" || q.ScriptSHA != "" || q.PodUID != m.uid || q.Timeout <= 0 || q.Timeout > 10 || q.Epoch < 0 || (q.Action != "read" && q.Epoch != 0) ||
		(q.Action != "start" && q.Action != "read" && q.Action != "status" && q.Action != "stop" && q.Action != "probe") || r.Schema != "cityverse.continuous/v1" || !tokenPattern.MatchString(r.Token) || r.RoundID == "" || len(r.RoundID) > 128 || r.Generation < 1 || r.Interval < 1 || r.Interval > 30 || len(r.Jobs) != 1 || r.SelectedRole != "client" || r.SelectedUID != m.uid || r.SelectedBoot != m.boot || r.SelectedNetns != m.netns {
		return r, nil, errors.New("invalid continuous reservation")
	}
	if q.Action == "probe" && (q.Probe == nil || q.Probe.validate(q.Timeout) != nil || !probeBindingPattern.MatchString(q.ProbeBinding)) {
		return r, nil, errors.New("invalid application probe profile")
	}
	if q.Action != "probe" && (q.Probe != nil || q.ProbeBinding != "") {
		return r, nil, errors.New("unexpected application probe profile")
	}
	n := 0
	for _, v := range r.Roles {
		if v.Role == "client" && v.UID == m.uid {
			if v.Pod != m.pod || v.Namespace != m.namespace || v.Boot != m.boot || v.Netns != m.netns {
				return r, nil, errors.New("foreign continuous role")
			}
			n++
		}
	}
	j := r.Jobs[0]
	if n != 1 || j.Key == "" || len(j.Key) > 128 || net.ParseIP(j.Endpoint) == nil || net.ParseIP(j.UEIP) == nil || j.Port < 1 || j.Port > 65535 || j.OfferedKbps < 1 || j.OfferedKbps > 20000 || !regexp.MustCompile(`^ueTun[0-9]+$`).MatchString(j.Tun) || (j.Direction != "ul" && j.Direction != "dl") || j.UEUID != m.uid || j.UEPod != m.pod || j.ReceiverUID == "" || j.ReceiverPod == "" {
		return r, nil, errors.New("invalid continuous binding")
	}
	return r, b, nil
}
func continuousSave(dir string, state continuousState) error {
	b, err := json.Marshal(state)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(dir, "state.next"), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(filepath.Join(dir, "state.next"), filepath.Join(dir, "state.json")); err != nil {
		return err
	}
	return syncDirectory(dir)
}

func syncDirectory(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
func continuousLoad(dir string, raw []byte) (continuousState, error) {
	var s continuousState
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return s, errors.New("continuous state unavailable")
	}
	b, err := read(filepath.Join(dir, "reservation.json"), 65536)
	if err != nil || !bytes.Equal(b, raw) {
		return s, errors.New("continuous reservation changed")
	}
	b, err = read(filepath.Join(dir, "state.json"), 4096)
	if err != nil || json.Unmarshal(b, &s) != nil {
		return s, errors.New("continuous dispatch unknown")
	}
	if (s.State != "RUNNING" && s.State != "STOPPED") || s.First < 0 || s.Cursor < s.First || s.Process.PID < 1 || s.Process.Group != strconv.Itoa(s.Process.PID) || s.Process.Boot == "" {
		return s, errors.New("continuous state invalid")
	}
	if ticks, e := strconv.ParseUint(s.Process.Start, 10, 64); e != nil || ticks == 0 {
		return s, errors.New("continuous process start invalid")
	}
	return s, nil
}
func nativeContinuousProcess(pid int, boot string) (continuousProcess, error) {
	p := continuousProcess{PID: pid, Boot: boot}
	b, err := read(fmt.Sprintf("/proc/%d/stat", pid), 8192)
	if err != nil {
		return p, err
	}
	i := strings.LastIndexByte(string(b), ')')
	if i < 0 {
		return p, errors.New("invalid continuous process")
	}
	v := strings.Fields(string(b[i+1:]))
	if len(v) < 20 || v[0] == "Z" {
		return p, errors.New("continuous process not alive")
	}
	p.Start, p.Group = v[19], v[2]
	if p.Group != strconv.Itoa(pid) {
		return p, errors.New("foreign continuous process group")
	}
	return p, nil
}
func continuousAlive(p continuousProcess) bool {
	actual, err := nativeContinuousProcess(p.PID, p.Boot)
	return err == nil && actual == p
}
func continuousGroupAbsent(p continuousProcess) (bool, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		b, err := read(filepath.Join("/proc", e.Name(), "stat"), 8192)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return false, err
		}
		i := strings.LastIndexByte(string(b), ')')
		if i < 0 {
			return false, errors.New("invalid process census")
		}
		v := strings.Fields(string(b[i+1:]))
		if len(v) < 20 {
			return false, errors.New("partial process census")
		}
		if v[2] == p.Group && v[0] != "Z" {
			return false, nil
		}
	}
	return true, nil
}
func continuousClock(boot string) (map[string]any, error) {
	before := float64(time.Now().UnixNano()) / 1e9
	b, err := read("/proc/uptime", 256)
	if err != nil {
		return nil, err
	}
	v := strings.Fields(string(b))
	if len(v) < 1 {
		return nil, errors.New("clock unavailable")
	}
	up, err := strconv.ParseFloat(v[0], 64)
	if err != nil {
		return nil, err
	}
	return map[string]any{"boot_id": boot, "wall_before": before, "wall_after": float64(time.Now().UnixNano()) / 1e9, "boottime_before": up, "boottime_after": up + .01}, nil
}
func (m *manager) continuous(ctx context.Context, q request, root string) (string, error) {
	r, raw, err := m.continuousReservation(q)
	if err != nil {
		return "", err
	}
	release, err := m.acquireTokenMode(ctx, r.Token, q.Action == "start" || q.Action == "stop")
	if err != nil {
		return "", err
	}
	defer release()
	dir := filepath.Join(root, "cityverse-continuous-"+r.Token)
	if q.Action == "start" {
		unlockStart, e := m.acquireToken(ctx, "continuous-admission")
		if e != nil {
			return "", e
		}
		defer unlockStart()
		entries, e := os.ReadDir(root)
		if e != nil {
			return "", e
		}
		for _, entry := range entries {
			if !strings.HasPrefix(entry.Name(), "cityverse-continuous-") {
				continue
			}
			b, e := read(filepath.Join(root, entry.Name(), "reservation.json"), 65536)
			if e != nil {
				return "", errors.New("prior continuous dispatch unknown")
			}
			var old continuousReservation
			if json.Unmarshal(b, &old) != nil {
				return "", errors.New("prior continuous owner unknown")
			}
			if old.RoundID == r.RoundID && old.Generation == r.Generation {
				for _, j := range old.Jobs {
					if j.Key == r.Jobs[0].Key {
						return "", errors.New("continuous job already claimed")
					}
				}
			}
		}
		if err = ctx.Err(); err != nil {
			return "", err
		}
		if err = os.Mkdir(dir, 0700); err != nil {
			return "", errors.New("continuous already claimed; readback required")
		}
		f, e := os.OpenFile(filepath.Join(dir, "reservation.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			return "", e
		}
		_, e = f.Write(raw)
		if e == nil {
			e = f.Sync()
		}
		f.Close()
		if e != nil {
			return "", e
		}
		if e = syncDirectory(dir); e != nil {
			return "", e
		}
		if e = syncDirectory(root); e != nil {
			return "", e
		}
		j := r.Jobs[0]
		argv := []string{"-c", j.Endpoint, "-p", strconv.Itoa(j.Port), "-u", "-b", strconv.Itoa(j.OfferedKbps * 1000), "-t", "0", "-l", "1200", "-B", j.UEIP, "--bind-dev", j.Tun, "--connect-timeout", strconv.Itoa(int(q.Timeout * 1000)), "--json-stream", "--forceflush", "-i", strconv.Itoa(r.Interval)}
		if j.Direction == "dl" {
			argv = append(argv, "-R")
		}
		cmd := exec.Command("iperf3", argv...)
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		cmd.Stderr = io.Discard
		out, e := cmd.StdoutPipe()
		if e != nil {
			return "", e
		}
		if e = ctx.Err(); e != nil {
			out.Close()
			return "", e
		}
		if e = cmd.Start(); e != nil {
			return "", e
		}
		p, e := nativeContinuousProcess(cmd.Process.Pid, m.boot)
		if e != nil {
			return "", e
		}
		s := continuousState{State: "RUNNING", Process: p}
		if e = continuousSave(dir, s); e != nil {
			return "", e
		}
		go m.continuousStream(r.Token, dir, raw, cmd, out)
	}
	s, err := continuousLoad(dir, raw)
	if err != nil {
		return "", err
	}
	if s.Process.Boot != m.boot || s.Process.PID < 1 || s.Process.Group != strconv.Itoa(s.Process.PID) {
		return "", errors.New("continuous incarnation changed")
	}
	absent := false
	if q.Action == "stop" {
		if continuousAlive(s.Process) {
			if err = syscall.Kill(s.Process.PID, syscall.SIGINT); err != nil {
				return "", err
			}
		}
		for {
			absent, err = continuousGroupAbsent(s.Process)
			if err != nil {
				return "", err
			}
			if absent {
				break
			}
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
		s.State = "STOPPED"
		if err = continuousSave(dir, s); err != nil {
			return "", err
		}
	} else if s.State == "RUNNING" && !continuousAlive(s.Process) {
		return "", errors.New("continuous native process unavailable")
	}
	if s.State == "STOPPED" {
		absent, err = continuousGroupAbsent(s.Process)
		if err != nil || !absent {
			return "", errors.New("continuous stopped absence unavailable")
		}
	}
	if q.Action == "probe" {
		if s.State != "RUNNING" {
			return "", errors.New("application probe requires a running workload")
		}
		result, err := m.applicationProbe(ctx, r, *q.Probe)
		if err != nil || !continuousAlive(s.Process) {
			return "", errors.New("application probe workload changed or unavailable")
		}
		result.ReservationDigest = digest(raw)
		result.ProbeBinding = q.ProbeBinding
		result.Process = s.Process
		result.SenderClockDomain = "traffic-manager-process:" + digest([]byte(m.boot+":"+m.netns+":"+strconv.Itoa(s.Process.PID)+":"+s.Process.Start))
		b, err := json.Marshal(result)
		return string(b), err
	}
	lines := []string{}
	cursor := q.Epoch
	if q.Action == "read" {
		if s.StreamError || cursor < s.First || cursor > s.Cursor {
			return "", errors.New("continuous stream cursor unavailable")
		}
		size := 0
		for cursor < s.Cursor && size < 65536 && len(lines) < 128 {
			b, e := read(filepath.Join(dir, fmt.Sprintf("line-%020d", cursor)), 65536)
			if e != nil {
				return "", e
			}
			if size+len(b) > 65536 {
				break
			}
			lines = append(lines, string(b))
			cursor += int64(len(b))
			size += len(b)
		}
	} else {
		cursor = s.Cursor
	}
	clock, err := continuousClock(m.boot)
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(map[string]any{"schemaVersion": "cityverse.continuous-receipt/v1", "token": r.Token, "reservationDigest": digest(raw), "state": s.State, "process": s.Process, "clock": clock, "cursor": cursor, "lines": lines, "absenceProven": absent})
	return string(b), err
}
func (m *manager) continuousStream(token, dir string, raw []byte, cmd *exec.Cmd, out io.ReadCloser) {
	defer out.Close()
	reader := bufio.NewReaderSize(out, 65536)
	for {
		line, err := reader.ReadSlice('\n')
		if len(line) > 0 {
			release, e := m.acquireTokenMode(context.Background(), token, false)
			if e != nil {
				break
			}
			s, e := continuousLoad(dir, raw)
			// A buffered line can wait behind stop's token lock. Its receipt freezes the
			// cursor and permits cleanup, so never write to a stopped reservation.
			if e == nil && s.State == "RUNNING" {
				if err != nil || len(line) > 65536 {
					s.StreamError = true
				} else {
					e = os.WriteFile(filepath.Join(dir, fmt.Sprintf("line-%020d", s.Cursor)), line, 0600)
					if e == nil {
						s.Cursor += int64(len(line))
						for s.Cursor-s.First > 1048576 {
							old, oe := read(filepath.Join(dir, fmt.Sprintf("line-%020d", s.First)), 65536)
							if oe != nil {
								e = oe
								break
							}
							os.Remove(filepath.Join(dir, fmt.Sprintf("line-%020d", s.First)))
							s.First += int64(len(old))
						}
					}
					if e != nil {
						s.StreamError = true
					}
				}
				continuousSave(dir, s)
			}
			release()
		}
		if err != nil && err != bufio.ErrBufferFull {
			break
		}
	}
	cmd.Wait()
}
func (m *manager) continuousCensus(root, name string, processes []map[string]string) (map[string]any, error) {
	dir := filepath.Join(root, name)
	raw, err := read(filepath.Join(dir, "reservation.json"), 65536)
	if err != nil {
		return nil, err
	}
	q := request{Mode: "continuous", Action: "status", Encoded: base64.StdEncoding.EncodeToString(raw), PodUID: m.uid, Timeout: 1}
	r, _, err := m.continuousReservation(q)
	if err != nil || name != "cityverse-continuous-"+r.Token {
		return nil, errors.New("continuous census owner changed")
	}
	s, err := continuousLoad(dir, raw)
	if err != nil {
		return nil, err
	}
	if s.Process.Boot != m.boot || s.Process.PID < 1 || s.Process.Group != strconv.Itoa(s.Process.PID) || (s.State != "RUNNING" && s.State != "STOPPED") {
		return nil, errors.New("continuous census incarnation changed")
	}
	if s.State == "RUNNING" && !continuousAlive(s.Process) {
		return nil, errors.New("continuous census process changed")
	}
	if s.State == "STOPPED" {
		ok, e := continuousGroupAbsent(s.Process)
		if e != nil || !ok {
			return nil, errors.New("continuous census stop unproven")
		}
	}
	j := r.Jobs[0]
	matches := 0
	for _, p := range processes {
		if p["processGroup"] != s.Process.Group {
			continue
		}
		if p["pid"] != strconv.Itoa(s.Process.PID) || p["startTicks"] != s.Process.Start || p["mode"] != "client" || p["address"] != j.Endpoint || p["port"] != strconv.Itoa(j.Port) || p["sourceAddress"] != j.UEIP || p["interface"] != j.Tun || (p["reverse"] == "true") != (j.Direction == "dl") {
			return nil, errors.New("continuous census foreign process")
		}
		p["jobRef"], p["key"], p["roundId"], p["generation"] = digest([]byte(r.Token)), j.Key, r.RoundID, strconv.Itoa(r.Generation)
		matches++
	}
	if s.State == "RUNNING" && matches != 1 {
		return nil, errors.New("continuous census missing process")
	}
	return map[string]any{"jobRef": digest([]byte(r.Token)), "reservationDigest": digest(raw), "roundId": r.RoundID, "generation": r.Generation, "role": "client", "state": s.State, "pid": strconv.Itoa(s.Process.PID), "startTicks": s.Process.Start, "processGroup": s.Process.Group, "workerEpoch": digest([]byte(m.boot + ":" + m.netns + ":" + strconv.Itoa(s.Process.PID) + ":" + s.Process.Start)), "roles": r.Roles, "bindings": r.Jobs}, nil
}

func (m *manager) status(r reservation, raw []byte) (string, error) {
	dir := "/tmp/cityverse-detached-" + r.Token
	if info, err := os.Lstat(dir); err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("state unavailable")
	}
	b, err := read(dir+"/reservation.json", 65536)
	if err != nil || !bytes.Equal(b, raw) {
		return "", errors.New("reservation changed")
	}
	sha := digest(raw)
	claim, err := read(dir+"/claim", 256)
	if err != nil || string(claim) != fmt.Sprintf("%s %s %s\n", sha, m.boot, m.netns) {
		return "", errors.New("claim changed")
	}
	p, err := read(dir+"/process", 128)
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(p))
	if len(fields) != 3 {
		return "", errors.New("invalid process")
	}
	for _, f := range fields {
		v, err := strconv.ParseUint(f, 10, 63)
		if err != nil || v == 0 {
			return "", errors.New("invalid process")
		}
	}
	state := "ARMED"
	for _, v := range []struct{ file, state string }{{"seal", "SEALED"}, {"cancelled", "CANCELLED"}, {"failed", "FAILED"}, {"listening", "LISTENING"}, {"release", "RUNNING"}} {
		if info, err := os.Lstat(dir + "/" + v.file); err == nil {
			if !info.Mode().IsRegular() {
				return "", errors.New("invalid marker")
			}
			state = v.state
			break
		} else if !os.IsNotExist(err) {
			return "", err
		}
	}
	release := "-"
	if b, err := read(dir+"/release", 32); err == nil {
		release = strings.TrimSpace(string(b))
		if v, err := strconv.ParseUint(release, 10, 63); err != nil || v == 0 {
			return "", errors.New("invalid release")
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}
	if state == "ARMED" || state == "LISTENING" || state == "RUNNING" {
		b, err := read("/proc/"+fields[0]+"/stat", 8192)
		if err != nil {
			return "", err
		}
		i := strings.LastIndexByte(string(b), ')')
		if i < 0 {
			return "", errors.New("invalid proc")
		}
		v := strings.Fields(string(b[i+1:]))
		if len(v) < 20 || v[0] == "Z" || v[2] != fields[2] || v[19] != fields[1] || fields[0] != fields[2] {
			return "", errors.New("process identity changed")
		}
	}
	return fmt.Sprintf("STATUSv1 %s %s %s %s %s %s %s %s %s\n", r.Token, state, sha,
		fields[0], fields[1], fields[2], m.boot, m.netns, release), nil
}

// boundedBuffer never accumulates an unbounded worker stdout/stderr stream.
type boundedBuffer struct {
	bytes.Buffer
	maximum int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	if b.Len()+len(p) > b.maximum {
		return 0, errors.New("worker output exceeded bound")
	}
	return b.Buffer.Write(p)
}
func (m *manager) acquireToken(ctx context.Context, token string) (func(), error) {
	return m.acquireTokenMode(ctx, token, true)
}

func (m *manager) acquireTokenMode(ctx context.Context, token string, writer bool) (func(), error) {
	m.mu.Lock()
	entry := m.locks[token]
	if entry == nil {
		if len(m.locks) >= 256 {
			m.mu.Unlock()
			return nil, errors.New("manager reservation capacity exhausted")
		}
		entry = &tokenLock{}
		m.locks[token] = entry
	}
	entry.refs++ // Register before waiting: holders must not evict a waiter's lock.
	if writer {
		entry.writers++
	}
	m.mu.Unlock()
	unref := func() {
		m.mu.Lock()
		entry.refs--
		if writer {
			entry.writers--
		}
		if entry.refs == 0 && m.locks[token] == entry {
			delete(m.locks, token)
		}
		m.mu.Unlock()
	}
	for !entry.mutex.TryLock() {
		select {
		case <-ctx.Done():
			unref()
			return nil, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	return func() {
		entry.mutex.Unlock()
		unref()
	}, nil
}

func (m *manager) execute(ctx context.Context, q request) (string, error) {
	if q.Mode == "continuous" {
		root := m.observationStateRoot
		if root == "" {
			root = "/tmp"
		}
		return m.continuous(ctx, q, root)
	}
	r, raw, err := m.validate(q)
	if err != nil {
		return "", err
	}
	if q.Mode == "batch" {
		return m.run(ctx, q, []string{"-c", m.scripts[q.ScriptSHA], "cityverse-batch", q.Action, q.Token, strconv.FormatInt(q.Epoch, 10), q.Encoded})
	}
	if q.Action == "identity" {
		return fmt.Sprintf("IDENTITYv1 %s %s\n", m.boot, m.netns), nil
	}
	if q.Action == "census" {
		proc, root := m.observationProcRoot, m.observationStateRoot
		if proc == "" {
			proc = "/proc"
		}
		if root == "" {
			root = "/tmp"
		}
		return m.census(ctx, proc, root)
	}
	if q.Action == "absence" {
		paths, err := filepath.Glob("/proc/[0-9]*/comm")
		if err != nil {
			return "", err
		}
		for _, path := range paths {
			b, err := read(path, 256)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return "", err
			}
			if strings.TrimSpace(string(b)) == "iperf3" {
				return "busy", nil
			}
		}
		return "absent", nil
	}
	if q.Action == "status" {
		return m.status(r, raw)
	}
	release, err := m.acquireToken(ctx, r.Token)
	if err != nil {
		return "", err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if q.Action == "capability" && r.Schema == "cityverse.detached-shard/v2" &&
		q.ScriptSHA == m.tunedSHA && m.capabilityScript != "" {
		// Bash command substitution in the full worker removes all trailing LF.
		// Preserve those exact bytes and the original child sed/identity checks;
		// do not re-encode JSON or format the receipt from parsed fields.
		raw = bytes.TrimRight(raw, "\n")
		return m.run(ctx, q, []string{"-c", m.capabilityScript, "cityverse-capability",
			q.Action, string(raw), strconv.FormatInt(q.Epoch, 10), digest(raw)})
	}
	return m.run(ctx, q, []string{"-c", m.scripts[q.ScriptSHA], "cityverse-detached", q.Action, q.Encoded, strconv.FormatInt(q.Epoch, 10)})
}

func (m *manager) run(ctx context.Context, q request, args []string) (string, error) {
	cmd := exec.CommandContext(ctx, "bash", args...)
	out, stderr := &boundedBuffer{maximum: 7*1024*1024 + 512}, &boundedBuffer{maximum: 1024}
	cmd.Stdout, cmd.Stderr = out, stderr
	cmd.WaitDelay = 100 * time.Millisecond
	dispatched := time.Now()
	m.mu.Lock()
	err := cmd.Start()
	if err == nil {
		m.children[cmd.Process.Pid] = true
	}
	m.mu.Unlock()
	if err != nil {
		return "", errors.New("worker dispatch failed")
	}
	log.Printf("traffic control action=%s phase=spawn elapsedSeconds=%.6f", q.Action, time.Since(dispatched).Seconds())
	err = cmd.Wait()
	m.mu.Lock()
	delete(m.children, cmd.Process.Pid)
	m.mu.Unlock()
	if err != nil {
		code := -1
		var exited *exec.ExitError
		if errors.As(err, &exited) {
			code = exited.ExitCode()
		}
		log.Printf("traffic control action=%s phase=wait elapsedSeconds=%.6f exitCode=%d deadline=%t", q.Action, time.Since(dispatched).Seconds(), code, ctx.Err() != nil)
		return "", errors.New("worker command failed")
	}
	log.Printf("traffic control action=%s phase=complete elapsedSeconds=%.6f", q.Action, time.Since(dispatched).Seconds())
	return out.String(), nil
}

// Caller holds m.mu. Read locks still serialize access to immutable identity
// and raw-stream cursor state, but do not claim an in-flight native mutation.
func (m *manager) nativeLockCount() int {
	n := 0
	for _, entry := range m.locks {
		n += entry.writers
	}
	return n
}

func nativeControlMutation(q request) bool {
	if q.Mode == "continuous" {
		return q.Action != "read" && q.Action != "status"
	}
	if q.Mode == "" {
		switch q.Action {
		case "identity", "absence", "census", "status":
			return false
		}
	}
	// Script-backed capability/collect and all batch actions remain fenced:
	// they are not certified pure native reads by the direct implementations.
	return true
}

func (m *manager) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method == "GET" && req.URL.RequestURI() == "/healthz" {
		w.Write([]byte("ok\n"))
		return
	}
	if req.Method != "POST" || req.URL.RequestURI() != "/v1/control" {
		http.Error(w, "not found", 404)
		return
	}
	var q request
	decoder := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxBody))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&q) != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid request", 400)
		return
	}
	if _, _, err := m.validate(q); err != nil {
		http.Error(w, "invalid control", 400)
		return
	}
	ctx, cancel := context.WithTimeout(req.Context(), time.Duration(q.Timeout*float64(time.Second)))
	defer cancel()
	// Register valid requests before waiting for a worker slot. A quiet process
	// list is not absence while a native command is waiting to dispatch.
	if nativeControlMutation(q) {
		m.mu.Lock()
		m.activeControls++
		m.controlRevision++
		m.mu.Unlock()
		defer func() {
			m.mu.Lock()
			m.activeControls--
			m.controlRevision++
			m.mu.Unlock()
		}()
	}
	slots := m.slots
	if q.Mode == "batch" && (q.Action == "server" || q.Action == "client") {
		slots = m.longSlots
	}
	select {
	case slots <- struct{}{}:
		defer func() { <-slots }()
	case <-ctx.Done():
		http.Error(w, "deadline", 504)
		return
	}
	result, err := m.execute(ctx, q)
	if err != nil || ctx.Err() != nil {
		// Log only fixed failure reasons / filesystem errors; never request bytes,
		// worker output or request bytes.
		log.Printf("traffic control action=%s phase=reject reason=%q deadline=%t", q.Action, err, ctx.Err() != nil)
		http.Error(w, "control unavailable", 409)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=us-ascii")
	w.Header().Set("Content-Length", strconv.Itoa(len(result)))
	io.WriteString(w, result)
}

// census reads process identities and all supported durable worker directories.
// It never invokes a script, creates a probe or repairs an incomplete record.
// Raw reservations, tokens, argv and environment variables are not returned.
func nativeInterfaceAddresses(name string) ([]string, error) {
	iface, err := net.InterfaceByName(name)
	if err != nil {
		return nil, err
	}
	addresses, err := iface.Addrs()
	if err != nil {
		return nil, err
	}
	ips := []string{}
	for _, address := range addresses {
		ip, _, err := net.ParseCIDR(address.String())
		if err != nil {
			return nil, err
		}
		if ip.To4() != nil {
			ips = append(ips, ip.String())
		}
	}
	return ips, nil
}
func (m *manager) census(ctx context.Context, procRoot, stateRoot string) (string, error) {
	opened := time.Now().UTC()
	m.mu.Lock()
	revision, inflight := m.controlRevision, m.activeControls
	locks, children := m.nativeLockCount(), len(m.children)
	m.mu.Unlock()
	scan := func() (map[string]any, error) {
		if ctx.Err() != nil {
			return nil, errors.New("census deadline")
		}
		entries, err := os.ReadDir(procRoot)
		if err != nil {
			return nil, errors.New("process census unavailable")
		}
		processes := []map[string]string{}
		identities := []string{}
		managerStart := ""
		for _, entry := range entries {
			if _, err := strconv.ParseUint(entry.Name(), 10, 63); err != nil {
				continue
			}
			if ctx.Err() != nil {
				return nil, errors.New("census deadline")
			}
			stat, err := read(filepath.Join(procRoot, entry.Name(), "stat"), 8192)
			if err != nil {
				return nil, errors.New("process census changed")
			}
			end := strings.LastIndexByte(string(stat), ')')
			start := strings.IndexByte(string(stat), '(')
			if end < 0 || start < 0 || end <= start {
				return nil, errors.New("process identity invalid")
			}
			fields := strings.Fields(string(stat[end+1:]))
			if len(fields) < 20 {
				return nil, errors.New("process identity incomplete")
			}
			// R and S are ordinary scheduling phases of the same live
			// incarnation, not an ownership change. Keep blocked/stopped/idle
			// states distinct; dead or unrecognized states cannot prove census.
			state := fields[0]
			switch state {
			case "R", "S":
				state = "live"
			case "D", "T", "t", "I":
			default:
				return nil, errors.New("process census state unavailable")
			}
			identities = append(identities, entry.Name()+":"+fields[19]+":"+fields[2]+":"+state)
			if entry.Name() == strconv.Itoa(os.Getpid()) {
				managerStart = fields[19]
			}
			if string(stat[start+1:end]) == "iperf3" && fields[0] != "Z" {
				process := map[string]string{"pid": entry.Name(), "startTicks": fields[19], "processGroup": fields[2],
					"connectionEpoch": digest([]byte(m.boot + ":" + m.netns + ":" + entry.Name() + ":" + fields[19]))}
				argv, err := read(filepath.Join(procRoot, entry.Name(), "cmdline"), 8192)
				if err != nil {
					return nil, errors.New("process arguments unavailable")
				}
				args := strings.Split(string(argv), "\x00")
				for i := 1; i < len(args); i++ {
					switch args[i] {
					case "-c", "-B", "-p", "--bind-dev":
						if i+1 >= len(args) {
							return nil, errors.New("process arguments incomplete")
						}
						field := map[string]string{"-c": "address", "-B": "boundSource", "-p": "port", "--bind-dev": "interface"}[args[i]]
						if process[field] != "" {
							return nil, errors.New("ambiguous process arguments")
						}
						if args[i] == "-c" {
							process["mode"] = "client"
						}
						process[field] = args[i+1]
						i++
					case "-s":
						process["mode"] = "server"
					case "-R":
						process["reverse"] = "true"
					}
				}
				if process["mode"] == "client" && process["interface"] != "" {
					addresses := m.interfaceAddresses
					if addresses == nil {
						addresses = nativeInterfaceAddresses
					}
					ips, err := addresses(process["interface"])
					if err != nil {
						return nil, err
					}
					if process["boundSource"] != "" {
						found := false
						for _, ip := range ips {
							if ip == process["boundSource"] {
								found = true
							}
						}
						if !found {
							return nil, errors.New("bound source changed")
						}
						process["sourceAddress"] = process["boundSource"]
					} else if len(ips) == 1 {
						process["sourceAddress"] = ips[0]
					}
				}
				if process["mode"] == "server" {
					process["address"] = process["boundSource"]
				}
				processes = append(processes, process)
			}
		}
		if managerStart == "" {
			return nil, errors.New("manager incarnation unavailable")
		}
		sort.Strings(identities)
		entries, err = os.ReadDir(stateRoot)
		if err != nil {
			return nil, errors.New("job census unavailable")
		}
		jobs := []map[string]any{}
		active := 0
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "cityverse-continuous-") {
				job, err := m.continuousCensus(stateRoot, entry.Name(), processes)
				if err != nil {
					return nil, err
				}
				jobs = append(jobs, job)
				if job["state"] == "RUNNING" {
					active++
				}
				continue
			}
			if !strings.HasPrefix(entry.Name(), "cityverse-") {
				continue
			}
			if ctx.Err() != nil {
				return nil, errors.New("census deadline")
			}
			// Batch workers do not persist the full detached ownership contract.
			// Their presence is explicitly unsupported, never omitted as zero.
			if !strings.HasPrefix(entry.Name(), "cityverse-detached-") || entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
				return nil, errors.New("unsupported worker state")
			}
			token := strings.TrimPrefix(entry.Name(), "cityverse-detached-")
			if !tokenPattern.MatchString(token) {
				return nil, errors.New("job identity invalid")
			}
			raw, err := read(filepath.Join(stateRoot, entry.Name(), "reservation.json"), 65536)
			if err != nil {
				return nil, errors.New("job reservation incomplete")
			}
			var r reservation
			var owner struct {
				RoundID    string `json:"roundId"`
				Generation int    `json:"generation"`
				Jobs       []struct {
					Key         string `json:"key"`
					Endpoint    string `json:"endpoint"`
					Port        int    `json:"port"`
					UEIP        string `json:"ueIp"`
					Tun         string `json:"tun"`
					Direction   string `json:"direction"`
					UEPod       string `json:"uePod"`
					UEUID       string `json:"ueUid"`
					ReceiverPod string `json:"receiverPod"`
					ReceiverUID string `json:"receiverUid"`
				} `json:"jobs"`
			}
			if json.Unmarshal(raw, &r) != nil || json.Unmarshal(raw, &owner) != nil || r.Token != token || owner.RoundID == "" || owner.Generation < 1 || len(owner.Jobs) == 0 {
				return nil, errors.New("job owner invalid")
			}
			sha := m.detachedWorkerSHA(r.Schema)
			q := request{Action: "status", Encoded: base64.StdEncoding.EncodeToString(raw), ScriptSHA: sha, Timeout: 1, PodUID: m.uid}
			if _, _, err := m.validate(q); err != nil {
				return nil, errors.New("job owner changed")
			}
			// status uses the production /tmp authority; alternate roots are only
			// useful for empty-fixture tests, never an alternate runtime source.
			if stateRoot != "/tmp" {
				return nil, errors.New("job source unsupported")
			}
			status, err := m.status(r, raw)
			if err != nil {
				return nil, errors.New("job process changed")
			}
			f := strings.Fields(status)
			if len(f) != 10 {
				return nil, errors.New("job status incomplete")
			}
			if f[2] == "ARMED" || f[2] == "LISTENING" || f[2] == "RUNNING" {
				active++
			}
			jobs = append(jobs, map[string]any{"jobRef": digest([]byte(token)), "reservationDigest": digest(raw),
				"roundId": owner.RoundID, "generation": owner.Generation, "role": r.SelectedRole,
				"state": f[2], "pid": f[4], "startTicks": f[5], "processGroup": f[6],
				"workerEpoch": digest([]byte(m.boot + ":" + m.netns + ":" + f[4] + ":" + f[5])), "roles": r.Roles, "bindings": owner.Jobs})
			for _, process := range processes {
				if process["processGroup"] != f[6] {
					continue
				}
				matches := 0
				key := ""
				for _, binding := range owner.Jobs {
					selected := binding.UEUID == m.uid && r.SelectedRole == "client" || binding.ReceiverUID == m.uid && r.SelectedRole == "server"
					reverse := process["reverse"] == "true"
					if selected && process["mode"] == r.SelectedRole && process["address"] == binding.Endpoint && process["port"] == strconv.Itoa(binding.Port) &&
						(r.SelectedRole == "server" || process["interface"] == binding.Tun && process["sourceAddress"] == binding.UEIP && reverse == (binding.Direction == "dl")) {
						matches++
						key = binding.Key
					}
				}
				if matches == 1 {
					process["jobRef"], process["key"], process["roundId"], process["generation"] = digest([]byte(token)), key, owner.RoundID, strconv.Itoa(owner.Generation)
				}
			}
		}
		return map[string]any{"jobs": jobs, "activeJobs": active, "processes": processes,
			"processRevision": digest([]byte(strings.Join(identities, "\n"))), "managerStartTicks": managerStart}, nil
	}
	first, err := scan()
	if err != nil {
		return "", err
	}
	last, err := scan()
	if err != nil {
		return "", err
	}
	a, _ := json.Marshal(first)
	b, _ := json.Marshal(last)
	m.mu.Lock()
	stable := revision == m.controlRevision && inflight == m.activeControls && locks == m.nativeLockCount() && children == len(m.children)
	m.mu.Unlock()
	closed := time.Now().UTC()
	if !stable || !bytes.Equal(a, b) || ctx.Err() != nil || closed.Before(opened) {
		return "", errors.New("census fence changed")
	}
	last["schemaVersion"], last["complete"] = "cityverse.traffic-manager-census/v1", true
	last["podUid"], last["namespace"], last["bootId"], last["netns"] = m.uid, m.namespace, m.boot, m.netns
	last["controlRevision"], last["inflightJobs"] = revision, inflight+locks+children
	last["observedAt"], last["closedAt"] = float64(opened.UnixNano())/1e9, float64(closed.UnixNano())/1e9
	last["evidenceRef"] = "traffic-manager-census:" + digest(b)
	encoded, err := json.Marshal(last)
	if err != nil || len(encoded) > 1024*1024 {
		return "", errors.New("census oversized")
	}
	return string(encoded), nil
}

func (m *manager) reap() {
	entries, _ := os.ReadDir("/proc")
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}
		b, err := read(filepath.Join("/proc", entry.Name(), "stat"), 8192)
		if err != nil {
			continue
		}
		i := strings.LastIndexByte(string(b), ')')
		if i < 0 {
			continue
		}
		v := strings.Fields(string(b[i+1:]))
		if len(v) < 2 || v[0] != "Z" || v[1] != strconv.Itoa(os.Getpid()) {
			continue
		}
		m.mu.Lock()
		if !m.children[pid] {
			var status syscall.WaitStatus
			syscall.Wait4(pid, &status, syscall.WNOHANG, nil)
		}
		m.mu.Unlock()
	}
}

func (m *manager) shutdown() {
	continuousPaths, _ := filepath.Glob("/tmp/cityverse-continuous-*/reservation.json")
	for _, path := range continuousPaths {
		raw, err := read(path, 65536)
		if err != nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		m.continuous(ctx, request{Mode: "continuous", Action: "stop", Encoded: base64.StdEncoding.EncodeToString(raw), PodUID: m.uid, Timeout: 5}, "/tmp")
		cancel()
	}
	// Only exact reservations owned by this Pod/boot/netns can reach cancel.
	paths, _ := filepath.Glob("/tmp/cityverse-detached-*/reservation.json")
	var wg sync.WaitGroup
	for _, path := range paths {
		raw, err := read(path, 65536)
		if err != nil {
			continue
		}
		var r reservation
		if json.Unmarshal(raw, &r) != nil {
			continue
		}
		sha := m.detachedWorkerSHA(r.Schema)
		q := request{Action: "cancel", Encoded: base64.StdEncoding.EncodeToString(raw), ScriptSHA: sha, Timeout: 5, PodUID: m.uid}
		if _, _, err := m.validate(q); err != nil {
			continue
		}
		wg.Add(1)
		go func(q request) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			m.execute(ctx, q)
		}(q)
	}
	wg.Wait()
	m.reap()
}

func main() {
	if len(os.Args) == 6 && os.Args[1] == "--round-probe" {
		if err := roundProbe(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) == 3 && (os.Args[1] == "--application-echo" || os.Args[1] == "--application-echo-check") {
		if err := applicationEchoMain(os.Args[1], os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, "application echo unavailable")
			os.Exit(1)
		}
		return
	}
	m, err := newManager(os.Getenv("POD_UID"), os.Getenv("POD_NAME"), os.Getenv("POD_NAMESPACE"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "traffic manager configuration unavailable")
		os.Exit(1)
	}
	server := &http.Server{Addr: ":9084", Handler: m, ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout: 3 * time.Second, WriteTimeout: 53 * time.Second, IdleTimeout: 120 * time.Second, MaxHeaderBytes: 4096}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go func() {
		gcTicker := time.NewTicker(30 * time.Second)
		defer gcTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-gcTicker.C:
				if removed := m.gcClosed("/tmp"); removed > 0 {
					log.Printf("traffic closed-reservation gc removed=%d", removed)
				}
			case <-time.After(time.Second):
				m.reap()
			}
		}
	}()
	finished := make(chan struct{})
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		server.Shutdown(shutdown)
		m.shutdown()
		close(finished)
	}()
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		fmt.Fprintln(os.Stderr, "traffic manager listener unavailable")
		os.Exit(1)
	}
	<-finished
}
