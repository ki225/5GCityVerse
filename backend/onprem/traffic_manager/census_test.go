package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func censusFixture(t *testing.T) (*manager, string, string) {
	t.Helper()
	proc, state := t.TempDir(), t.TempDir()
	pid := strconv.Itoa(os.Getpid())
	if err := os.Mkdir(filepath.Join(proc, pid), 0700); err != nil {
		t.Fatal(err)
	}
	fields := make([]string, 20)
	for i := range fields {
		fields[i] = "1"
	}
	fields[0], fields[19] = "S", "1234"
	if err := os.WriteFile(filepath.Join(proc, pid, "stat"), []byte(fmt.Sprintf("%s (manager) %s", pid, strings.Join(fields, " "))), 0600); err != nil {
		t.Fatal(err)
	}
	return &manager{uid: "pod1", namespace: "city", boot: "boot", netns: "net:[1]", locks: map[string]*tokenLock{}, children: map[int]bool{}}, proc, state
}

func TestCensusEmptyFullRead(t *testing.T) {
	m, proc, state := censusFixture(t)
	raw, err := m.census(context.Background(), proc, state)
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]any
	if json.Unmarshal([]byte(raw), &value) != nil {
		t.Fatal("invalid JSON")
	}
	if value["complete"] != true || value["activeJobs"] != float64(0) || value["managerStartTicks"] != "1234" {
		t.Fatal(value)
	}
	if len(value["jobs"].([]any)) != 0 || len(value["processes"].([]any)) != 0 {
		t.Fatal(value)
	}
}

func TestCensusCountsWaitingControls(t *testing.T) {
	m, proc, state := censusFixture(t)
	m.activeControls = 1
	raw, err := m.census(context.Background(), proc, state)
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]any
	json.Unmarshal([]byte(raw), &value)
	if value["inflightJobs"] != float64(1) {
		t.Fatal(value)
	}
}

func TestCensusUnknownWorkerDirectoryIsNotAbsence(t *testing.T) {
	m, proc, state := censusFixture(t)
	os.Mkdir(filepath.Join(state, "cityverse-batch-unowned"), 0700)
	if _, err := m.census(context.Background(), proc, state); err == nil {
		t.Fatal("unsupported worker was omitted")
	}
}

func TestCensusMissingProcessAndDeadlineFailClosed(t *testing.T) {
	m, proc, state := censusFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.census(ctx, proc, state); err == nil {
		t.Fatal("expired census")
	}
	os.Mkdir(filepath.Join(proc, "9999999"), 0700)
	if _, err := m.census(context.Background(), proc, state); err == nil {
		t.Fatal("partial process census")
	}
}
