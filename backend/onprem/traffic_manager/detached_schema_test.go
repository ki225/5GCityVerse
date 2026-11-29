package main

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
)

func TestDetachedSchemaSelectsNamedWorker(t *testing.T) {
	m, err := newManager("uid", "pod", "ns")
	if err != nil {
		t.Fatal(err)
	}
	workerDigest := func(name string) string {
		t.Helper()
		b, err := scripts.ReadFile("scripts/" + name + ".sh")
		if err != nil {
			t.Fatal(err)
		}
		return digest(b)
	}
	legacy, tuned, batch := workerDigest("legacy"), workerDigest("tuned"), workerDigest("batch")
	// A legacy worker can mention the former marker, and a tuned worker can
	// rename it. Neither detail belongs to the reservation contract.
	m.scripts[legacy] = "# deadline_clock_before()"
	m.scripts[tuned] = "# renamed helper"
	client := role{Role: "client", Pod: m.pod, Namespace: m.namespace, UID: m.uid, Boot: m.boot, Netns: m.netns}
	r := reservation{Token: strings.Repeat("a", 32), SelectedRole: client.Role, SelectedUID: m.uid,
		SelectedBoot: m.boot, SelectedNetns: m.netns, Roles: []role{client}}
	for schema, expected := range map[string]string{
		"cityverse.detached-shard/v1": legacy, "cityverse.detached-shard/v2": tuned, "unknown": "",
	} {
		r.Schema = schema
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		for _, sha := range []string{legacy, tuned, batch} {
			q := request{Action: "status", PodUID: m.uid, Timeout: 1, ScriptSHA: sha, Encoded: base64.StdEncoding.EncodeToString(raw)}
			if _, _, err := m.validate(q); (err == nil) != (sha == expected) {
				t.Fatalf("schema %q worker %s: got %v", schema, sha, err)
			}
		}
	}
}
