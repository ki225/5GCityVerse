package sbi

import (
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"cityverse.local/nftrace"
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
		if !filepath.IsAbs(path) {
			panic("absolute managed QoS socket path required")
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
				serveManagedQosWire(conn, processor.DirectSessionRates)
			}
		}()
	})
}

func serveManagedQos(conn *net.UnixConn, apply func(processor.SessionQerRequest) (map[string]interface{}, error)) {
	serveManagedQosWire(conn, func(request processor.DirectQerRequest) (map[string]interface{}, error) {
		return apply(request.SessionQerRequest)
	})
}

func serveManagedQosWire(conn *net.UnixConn, apply func(processor.DirectQerRequest) (map[string]interface{}, error)) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	body := make([]byte, 65536)
	n, _, flags, _, err := conn.ReadMsgUnix(body, nil)
	if err != nil || flags&(syscall.MSG_TRUNC|syscall.MSG_CTRUNC) != 0 {
		return
	}
	var request struct {
		processor.DirectQerRequest
		Traceparent string `json:"traceparent"`
	}
	if json.Unmarshal(body[:n], &request) != nil || (request.Phase != "direct" && request.Phase != "read" && request.Phase != "policy-read") {
		return
	}
	var reply map[string]interface{}
	nftrace.Serve("SMF QoS "+request.Phase, request.Traceparent, func() error {
		reply, err = apply(request.DirectQerRequest)
		return err
	})
	if err != nil {
		reply = map[string]interface{}{"error": err.Error()}
	}
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	json.NewEncoder(conn).Encode(reply)
}
