package processor

import (
	"encoding/json"
	"errors"
	"net"
	"os"

	smf_context "github.com/free5gc/smf/internal/context"
)

// DirectQerRequest is the policy-read wire shape of the managed socket.
type DirectQerRequest struct {
	Identity SessionQerIdentity `json:"identity"`
	UEIP     string             `json:"ueIp"`
	Phase    string             `json:"phase"`
}

// DirectSessionRates reads, never writes, the policy update state and the UPF
// readback of one established PDU session, serialized against session release
// (QoS model: TS 23.501 §5.7; UPF QERs: TS 29.244 §5.4.4).
// The socket phase, UE IP and session reference checks are local safety policy,
// not 3GPP procedures.
func (p *Processor) DirectSessionRates(request DirectQerRequest) (map[string]interface{}, error) {
	id := request.Identity
	ueIP := net.ParseIP(request.UEIP).To4()
	if request.Phase != "policy-read" || id.SUPI == "" || id.SessionID < 1 || id.SessionID > 15 || ueIP == nil {
		return nil, errors.New("invalid phase, PDU identity or UE IPv4")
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
	return policyReadLocked(sm, os.Getenv("SMF_SESSION_QER_NETWORK_SCOPE"), origins), nil
}
