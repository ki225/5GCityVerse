package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestIndependentProcessRevisionLiveSchedulingAndIncarnation(t *testing.T) {
	m, proc, root := censusFixture(t)
	path := filepath.Join(proc, strconv.Itoa(os.Getpid()), "stat")
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	readRevision := func(state, start, group string) (string, error) {
		end := strings.LastIndexByte(string(original), ')')
		fields := strings.Fields(string(original[end+1:]))
		fields[0], fields[19], fields[2] = state, start, group
		if err := os.WriteFile(path, []byte(string(original[:end+1])+" "+strings.Join(fields, " ")), 0600); err != nil {
			t.Fatal(err)
		}
		raw, err := m.census(context.Background(), proc, root)
		if err != nil {
			return "", err
		}
		var receipt struct {
			Revision string `json:"processRevision"`
		}
		err = json.Unmarshal([]byte(raw), &receipt)
		return receipt.Revision, err
	}
	sleeping, err := readRevision("S", "1234", "1")
	if err != nil {
		t.Fatal(err)
	}
	running, err := readRevision("R", "1234", "1")
	if err != nil {
		t.Fatal(err)
	}
	if sleeping != running {
		t.Errorf("same live incarnation changed revision solely S -> R: %s != %s", sleeping, running)
	}
	for _, change := range []struct{ name, state, start, group string }{
		{"new-start", "S", "1235", "1"}, {"new-group", "S", "1234", "2"},
		{"blocked", "D", "1234", "1"}, {"stopped", "T", "1234", "1"},
	} {
		t.Run(change.name, func(t *testing.T) {
			revision, err := readRevision(change.state, change.start, change.group)
			if err != nil {
				t.Fatal(err)
			}
			if revision == sleeping {
				t.Fatal("distinct incarnation/state hidden")
			}
		})
	}
	for _, state := range []string{"Z", "X", "x", "?"} {
		t.Run("reject-"+state, func(t *testing.T) {
			if _, err := readRevision(state, "1234", "1"); err == nil {
				t.Fatal("dead or unknown process state accepted")
			}
		})
	}
}
