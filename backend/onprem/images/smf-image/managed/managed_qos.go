package sbi

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/free5gc/smf/internal/sbi/processor"
)

var managedQosOnce sync.Once

func managedQosEnabled() bool { return os.Getenv("CITYVERSE_MANAGED_QOS_SOCKET") != "" }

func startManagedQos() {
	if !managedQosEnabled() {
		return
	}
	managedQosOnce.Do(func() {
		path := os.Getenv("CITYVERSE_MANAGED_QOS_SOCKET")
		lock := os.Getenv("CITYVERSE_MANAGED_QOS_LOCK")
		if !filepath.IsAbs(path) || !filepath.IsAbs(lock) {
			panic("absolute managed QoS paths required")
		}
		info, err := os.Stat(lock)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			panic("private admission lock required")
		}
		addr := &net.UnixAddr{Name: path, Net: "unixpacket"}
		// Recreate the socket after a Pod restart. The directory lock
		// prevents removing the socket of a second live listener.
		dir, err := os.Open(filepath.Dir(path))
		if err != nil {
			panic(err)
		}
		if err := syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			panic(err)
		}
		if old, err := os.Lstat(path); err == nil {
			if old.Mode()&os.ModeSocket == 0 {
				panic("managed QoS socket path occupied")
			}
			if err := os.Remove(path); err != nil {
				panic(err)
			}
		} else if !os.IsNotExist(err) {
			panic(err)
		}
		listener, err := net.ListenUnix("unixpacket", addr)
		if err != nil {
			panic(err)
		}
		if err := os.Chmod(path, 0600); err != nil {
			panic(err)
		}
		go func() {
			defer dir.Close()
			for {
				conn, err := listener.AcceptUnix()
				if err != nil {
					return
				}
				serveManagedQos(conn, lock, applyManagedQos)
			}
		}()
	})
}

func serveManagedQos(conn *net.UnixConn, lock string, apply func(processor.SessionQerRequest) (processor.SessionQerView, error)) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	raw, err := conn.SyscallConn()
	if err != nil {
		return
	}
	var cred *syscall.Ucred
	if raw.Control(func(fd uintptr) {
		cred, _ = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}) != nil || cred == nil {
		return
	}
	body, control := make([]byte, 65536), make([]byte, syscall.CmsgSpace(4))
	n, oob, flags, _, err := conn.ReadMsgUnix(body, control)
	if err != nil {
		return
	}
	messages, err := syscall.ParseSocketControlMessage(control[:oob])
	if err != nil || len(messages) != 1 {
		return
	}
	fds, err := syscall.ParseUnixRights(&messages[0])
	if err != nil {
		return
	}
	for _, fd := range fds {
		defer syscall.Close(fd)
	}
	if len(fds) != 1 || flags&(syscall.MSG_TRUNC|syscall.MSG_CTRUNC) != 0 {
		return
	}
	var actual, commissioned syscall.Stat_t
	if syscall.Fstat(fds[0], &actual) != nil || syscall.Stat(lock, &commissioned) != nil ||
		actual.Dev != commissioned.Dev || actual.Ino != commissioned.Ino ||
		actual.Mode&syscall.S_IFMT != syscall.S_IFREG || actual.Uid != cred.Uid {
		return
	}
	// SCM_RIGHTS retains the same locked open file description while PFCP is
	// pending, even if the backend times out, disconnects or exits.
	if syscall.Flock(fds[0], syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return
	}
	var request processor.SessionQerRequest
	if json.Unmarshal(body[:n], &request) != nil || request.Phase != "apply" || request.Restore != nil {
		return
	}
	view, err := apply(request)
	if err != nil {
		return
	}
	reply, err := json.Marshal(map[string]interface{}{"accepted": true, "session_key": view.Key})
	if err == nil {
		conn.Write(reply)
	}
}

func applyManagedQos(request processor.SessionQerRequest) (processor.SessionQerView, error) {
	engine, err := processor.NewNativeSessionQerEngine()
	if err != nil {
		return processor.SessionQerView{}, err
	}
	return engine.Actuate(request)
}
