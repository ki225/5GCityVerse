package sbi

import (
	"encoding/json"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/free5gc/smf/internal/sbi/processor"
)

func TestManagedQosDirectRequest(t *testing.T) {
	for _, phase := range []string{"direct", "apply"} {
		dir := t.TempDir()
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
		body, err := json.Marshal(map[string]string{"phase": phase})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.Write(body); err != nil {
			t.Fatal(err)
		}
		called := false
		serveManagedQos(server, func(request processor.SessionQerRequest) (map[string]interface{}, error) {
			called = true
			return map[string]interface{}{"applied": true}, nil
		})
		client.SetReadDeadline(time.Now().Add(time.Second))
		var reply struct{ Applied bool }
		err = json.NewDecoder(client).Decode(&reply)
		client.Close()
		listener.Close()
		if called != (phase == "direct") || reply.Applied != called || (err == nil) != called {
			t.Fatal("unexpected response", phase, reply, err)
		}
	}
}
