package context

import (
	"sync"
	"time"
)

type sessionTargetKey struct {
	supi string
	pdu  int32
}

type sessionTarget struct{ name string }

var pendingSessionTargets sync.Map

// A selection applies to the next NAS activation of this specific PDU.
func SetNextSessionTarget(supi string, pdu int32, target string) {
	key := sessionTargetKey{supi, pdu}
	next := &sessionTarget{target}
	pendingSessionTargets.Store(key, next)
	time.AfterFunc(time.Minute, func() { pendingSessionTargets.CompareAndDelete(key, next) })
}

func directSessionCandidates(sm *SMContext, candidates []*UPNode) []*UPNode {
	if sm == nil {
		return candidates
	}
	next, ok := pendingSessionTargets.LoadAndDelete(sessionTargetKey{sm.Supi, sm.PDUSessionID})
	if !ok {
		return candidates
	}
	for _, candidate := range candidates {
		if candidate.Name == next.(*sessionTarget).name {
			return []*UPNode{candidate}
		}
	}
	return nil
}
