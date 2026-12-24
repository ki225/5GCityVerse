package processor

import (
	"encoding/json"
	"errors"
	"os"

	smf_context "github.com/free5gc/smf/internal/context"
)

// DirectSessionRates serializes the native PFCP change against session release.
func DirectSessionRates(request SessionQerRequest) (map[string]interface{}, error) {
	id, rates := request.Identity, request.Rates
	inspect := request.Phase == "inspect"
	if id.SUPI == "" || id.SessionID < 1 || id.SessionID > 15 ||
		(inspect && rates != (SessionQerRates{})) || (!inspect && (request.Phase != "direct" ||
		rates.UL < 1 || rates.UL > 500000 || rates.DL < 1 || rates.DL > 500000)) {
		return nil, errors.New("invalid PDU or AMBR rate")
	}
	origins := map[string]string{}
	if err := json.Unmarshal([]byte(os.Getenv("SMF_SESSION_QER_UPF_ORIGINS")), &origins); err != nil {
		return nil, err
	}
	sm := smf_context.GetSMContextById(id.SUPI, id.SessionID)
	if sm == nil {
		return nil, errors.New("PDU session not found")
	}
	sm.SMLock.Lock()
	defer sm.SMLock.Unlock()
	if sm.State() != smf_context.Active || smf_context.GetSMContextByRef(sm.Ref) != sm {
		return nil, errors.New("PDU session is no longer active")
	}
	read := func() (SessionQerRates, error) {
		view, err := nativeUPFSessionView(sm, os.Getenv("SMF_SESSION_QER_NETWORK_SCOPE"), origins)
		if err != nil {
			return SessionQerRates{}, err
		}
		return sessionRate(view)
	}
	before, err := read()
	if err != nil {
		return nil, err
	}
	if inspect {
		return map[string]interface{}{"observedAmbrKbps": before}, nil
	}
	if result := actuateSMContextQERLocked(sm, "", 0, "", rates.UL, rates.DL); result.Status != "applied" {
		return nil, errors.New("PFCP QER modification did not complete")
	}
	after, err := read()
	if err != nil {
		return nil, err
	}
	if after != rates {
		return nil, errors.New("PFCP readback differs from requested rates")
	}
	return map[string]interface{}{"beforeAmbrKbps": before, "afterAmbrKbps": after}, nil
}
