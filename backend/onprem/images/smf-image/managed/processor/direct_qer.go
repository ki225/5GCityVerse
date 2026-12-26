package processor

import (
	"encoding/json"
	"errors"
	"net"
	"os"

	smf_context "github.com/free5gc/smf/internal/context"
)

// DirectQerRequest adds the managed-socket fields to the exact-session wire shape.
type DirectQerRequest struct {
	SessionQerRequest
	UEIP          string          `json:"ueIp"`
	ExpectedRates SessionQerRates `json:"expectedAmbrKbps"`
}

// DirectSessionRates reads or changes one established PDU session's Session-AMBR
// (3GPP TS 23.501 §5.7.2) as enforced by the UPF QER, serialized against session
// release. It does not change the PCC session rule and is not dynamic PCC.
// The UE IP, session reference, owner and compare-and-set checks are local
// safety policy, not 3GPP procedures.
func DirectSessionRates(request DirectQerRequest) (map[string]interface{}, error) {
	id, rates, write := request.Identity, request.Rates, request.Phase == "direct"
	ueIP := net.ParseIP(request.UEIP).To4()
	if (!write && request.Phase != "read") || id.SUPI == "" || id.SessionID < 1 || id.SessionID > 15 || ueIP == nil {
		return nil, errors.New("invalid phase, PDU identity or UE IPv4")
	}
	if write && (id.Ref == "" || rates.UL < 1 || rates.UL > 500000 || rates.DL < 1 || rates.DL > 500000) {
		return nil, errors.New("invalid session reference or AMBR rate")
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
	if (id.Ref != "" && id.Ref != sm.Ref) || (id.Epoch != "" && id.Epoch != sm.Ref) || !ueIP.Equal(sm.PDUAddress) {
		return nil, errors.New("PDU session identity or UE IPv4 changed")
	}
	read := func() (SessionQerView, SessionQerRates, error) {
		view, err := nativeUPFSessionView(sm, os.Getenv("SMF_SESSION_QER_NETWORK_SCOPE"), origins)
		if err != nil {
			return view, SessionQerRates{}, err
		}
		rate, err := sessionRate(view)
		return view, rate, err
	}
	view, before, err := read()
	if err != nil {
		return nil, err
	}
	reply := map[string]interface{}{"beforeAmbrKbps": before, "establishedEpoch": sm.Ref, "smContextRef": sm.Ref}
	if !write {
		return reply, nil
	}
	if !sessionQerLegacyWriteAllowed(sm.Ref) {
		return nil, errors.New("session has an owned or unresolved exact-session policy")
	}
	// TS 23.501 §5.7.2.6 and TS 23.503 §6.1.3: never raise the
	// UPF limit beyond the SMF's current session authorization.
	cap := view.AuthorizedRates
	if cap == nil || rates.UL > cap.UL || rates.DL > cap.DL || before.UL > cap.UL || before.DL > cap.DL {
		return nil, errors.New("missing or insufficient session authorization")
	}
	if before != request.ExpectedRates {
		return nil, errors.New("AMBR changed since it was read")
	}
	// PFCP Session Modification of the QER MBR: 3GPP TS 29.244 §7.5.4.5.
	if result := actuateSMContextQERLocked(sm, "", 0, "", rates.UL, rates.DL); result.Status != "applied" {
		return nil, errors.New("PFCP QER modification did not complete: " + result.Error)
	}
	afterView, after, err := read()
	if err != nil {
		return nil, err
	}
	if afterView.SessionQerIdentity != view.SessionQerIdentity || after != rates {
		return nil, errors.New("PFCP readback differs from requested session or rates")
	}
	reply["afterAmbrKbps"] = after
	return reply, nil
}
