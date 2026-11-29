package sbi

import (
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/free5gc/smf/internal/sbi/processor"
)

func TestManagedQosRetainsOnlyCommissionedLock(t *testing.T) {
	for _, foreign := range []bool{false, true} {
		dir := t.TempDir()
		lock := filepath.Join(dir, "host.lock")
		probe, err := os.CreateTemp(dir, "probe")
		if err != nil {
			t.Fatal(err)
		}
		probe.Close()
		if err := os.WriteFile(lock, []byte{1}, 0600); err != nil {
			t.Fatal(err)
		}
		transfer := lock
		if foreign {
			transfer = probe.Name()
		}
		file, err := os.OpenFile(transfer, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		addr := &net.UnixAddr{Name: filepath.Join(dir, "s"), Net: "unixpacket"}
		listener, err := net.ListenUnix("unixpacket", addr)
		if err != nil {
			t.Fatal(err)
		}
		client, err := net.DialUnix("unixpacket", nil, addr)
		if err != nil {
			t.Fatal(err)
		}
		server, err := listener.AcceptUnix()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := client.WriteMsgUnix([]byte(`{"phase":"apply"}`), syscall.UnixRights(int(file.Fd())), nil); err != nil {
			t.Fatal(err)
		}
		file.Close()
		called := false
		serveManagedQos(server, lock, func(request processor.SessionQerRequest) (processor.SessionQerView, error) {
			called = true
			other, err := os.Open(lock)
			if err != nil {
				t.Fatal(err)
			}
			defer other.Close()
			if syscall.Flock(int(other.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != syscall.EWOULDBLOCK {
				t.Fatal("shared lock lost during PFCP")
			}
			return processor.SessionQerView{}, nil
		})
		client.SetReadDeadline(time.Now().Add(time.Second))
		_, err = client.Read(make([]byte, 128))
		client.Close()
		listener.Close()
		if called == foreign || (err == nil) == foreign {
			t.Fatal("wrong lock admission", foreign, err)
		}
	}
}
