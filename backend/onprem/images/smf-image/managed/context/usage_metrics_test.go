package context

import (
	"net"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/free5gc/openapi/models"
	"github.com/free5gc/pfcp/pfcpType"
)

func usageTestContext() *SMContext {
	sm := &SMContext{SmfPduSessionSmContextCreateData: &models.SmfPduSessionSmContextCreateData{Supi: "imsi-208930000000001"}}
	sm.PDUSessionID = 1
	sm.UrrIdMap = map[UrrType]uint32{N3N6_MBQE_URR: 1, N3N6_MAQE_URR: 2}
	return sm
}

func TestUsageReportsSumPerMeasurementAndDirection(t *testing.T) {
	store := &usageStore{totals: map[usageKey]*usageTotals{}}
	old := sessionUsage
	sessionUsage = store
	defer func() { sessionUsage = old }()

	sm := usageTestContext()
	node := pfcpType.NodeID{NodeIdType: pfcpType.NodeIdTypeIpv4Address, IP: net.ParseIP("172.22.4.20").To4()}
	periodic := &pfcpType.UsageReportTrigger{Perio: true}
	recordUsageReport(sm, node, UsageReport{UrrId: 1, UplinkVolume: 100, DownlinkVolume: 1000, UplinkPktNum: 1, DownlinkPktNum: 2}, periodic)
	recordUsageReport(sm, node, UsageReport{UrrId: 1, UplinkVolume: 50, DownlinkVolume: 500, UplinkPktNum: 1, DownlinkPktNum: 1}, nil)
	recordUsageReport(sm, node, UsageReport{UrrId: 2, UplinkVolume: 40, DownlinkVolume: 400}, periodic)
	recordUsageReport(sm, node, UsageReport{UrrId: 9, UplinkVolume: 1}, periodic)
	recordUsageReport(nil, node, UsageReport{UrrId: 1, UplinkVolume: 1}, periodic)
	// A volume threshold report repeats bytes the periodic counter also reports: left out.
	recordUsageReport(sm, node, UsageReport{UrrId: 1, UplinkVolume: 7000, DownlinkVolume: 7000}, &pfcpType.UsageReportTrigger{Volth: true})

	want := `
# HELP free5gc_smf_pdu_session_volume_bytes_total Bytes the UPF reported for a PDU session in PFCP usage reports (URR), summed over reports.
# TYPE free5gc_smf_pdu_session_volume_bytes_total counter
free5gc_smf_pdu_session_volume_bytes_total{direction="downlink",measurement="after_qos",pdu_session_id="1",supi="imsi-208930000000001",upf_node="172.22.4.20"} 400
free5gc_smf_pdu_session_volume_bytes_total{direction="downlink",measurement="before_qos",pdu_session_id="1",supi="imsi-208930000000001",upf_node="172.22.4.20"} 1500
free5gc_smf_pdu_session_volume_bytes_total{direction="downlink",measurement="unknown",pdu_session_id="1",supi="imsi-208930000000001",upf_node="172.22.4.20"} 0
free5gc_smf_pdu_session_volume_bytes_total{direction="uplink",measurement="after_qos",pdu_session_id="1",supi="imsi-208930000000001",upf_node="172.22.4.20"} 40
free5gc_smf_pdu_session_volume_bytes_total{direction="uplink",measurement="before_qos",pdu_session_id="1",supi="imsi-208930000000001",upf_node="172.22.4.20"} 150
free5gc_smf_pdu_session_volume_bytes_total{direction="uplink",measurement="unknown",pdu_session_id="1",supi="imsi-208930000000001",upf_node="172.22.4.20"} 1
`
	c := UsageCollector()
	if err := testutil.CollectAndCompare(c, strings.NewReader(want), "free5gc_smf_pdu_session_volume_bytes_total"); err != nil {
		t.Fatal(err)
	}
	if n := testutil.CollectAndCount(c, "free5gc_smf_pdu_session_usage_reports_total"); n != 3 {
		t.Fatalf("report series = %d, want 3", n)
	}
	reg := prometheus.NewRegistry()
	if err := reg.Register(c); err != nil {
		t.Fatal(err)
	}
	if store.totals[usageKey{"imsi-208930000000001", "1", "172.22.4.20", "before_qos"}].reports != 2 {
		t.Fatal("before_qos report count")
	}
	if time.Since(store.totals[usageKey{"imsi-208930000000001", "1", "172.22.4.20", "after_qos"}].lastReport) > time.Minute {
		t.Fatal("last report time not set")
	}
}
