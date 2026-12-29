package context

import (
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/free5gc/smf/internal/pfcp/pfcptype"
)

// PFCP usage reports (URR) carry the volume a UPF measured for one PDU session since its previous report. Upstream
// keeps them only for CHF charging and drops them when no charging rule matches. This file sums them per session,
// UPF, measurement point and direction and exposes the totals as Prometheus counters on the SMF metrics server.
//
// gtp5g keeps a separate counter per report trigger: volume threshold reports and periodic reports each cover all
// the traffic since their own previous report. Summing both would count every byte twice, so threshold reports are
// left out; periodic, query, modification and deletion reports read the periodic counter and are summed.
//
// Every PDU session has two URRs per UPF: one measured before QoS enforcement (offered traffic) and one after it
// (traffic the QER let through). Both are attached to the uplink and the downlink PDR, so one report splits into
// uplink and downlink volumes.

type usageKey struct {
	supi, session, upfNode, measurement string
}

type usageTotals struct {
	ulBytes, dlBytes, ulPackets, dlPackets uint64
	reports                                uint64
	lastReport                             time.Time
}

type usageStore struct {
	mu     sync.Mutex
	totals map[usageKey]*usageTotals
}

var sessionUsage = &usageStore{totals: map[usageKey]*usageTotals{}}

// usageMeasurement names the measurement point of a URR of this session: "before_qos", "after_qos" or "unknown".
func usageMeasurement(sm *SMContext, urrID uint32) string {
	for kind, id := range sm.UrrIdMap {
		if id == urrID {
			if kind.IsBeforeQos() {
				return "before_qos"
			}
			return "after_qos"
		}
	}
	return "unknown"
}

func sessionSupi(sm *SMContext) string {
	if sm.Smf_PDUSess_SmContextCreateData == nil {
		return ""
	}
	return sm.Supi
}

// recordUsageReport adds one usage report to the totals. It never blocks the PFCP path for long and never fails.
func recordUsageReport(sm *SMContext, nodeID pfcptype.NodeID, report UsageReport) {
	if sm == nil || report.volumeThreshold {
		return
	}
	key := usageKey{
		supi:        sessionSupi(sm),
		session:     strconv.Itoa(int(sm.PDUSessionID)),
		upfNode:     nodeID.String(),
		measurement: usageMeasurement(sm, report.UrrId),
	}
	sessionUsage.add(key, report, time.Now())
}

func (s *usageStore) add(key usageKey, report UsageReport, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.totals[key]
	if t == nil {
		t = &usageTotals{}
		s.totals[key] = t
	}
	t.ulBytes += report.UplinkVolume
	t.dlBytes += report.DownlinkVolume
	t.ulPackets += report.UplinkPktNum
	t.dlPackets += report.DownlinkPktNum
	t.reports++
	t.lastReport = at
}

var (
	usageLabels   = []string{"supi", "pdu_session_id", "upf_node", "measurement", "direction"}
	reportLabels  = []string{"supi", "pdu_session_id", "upf_node", "measurement"}
	usageBytes    = prometheus.NewDesc("free5gc_smf_pdu_session_volume_bytes_total", "Bytes the UPF reported for a PDU session in PFCP usage reports (URR), summed over reports.", usageLabels, nil)
	usagePackets  = prometheus.NewDesc("free5gc_smf_pdu_session_packets_total", "Packets the UPF reported for a PDU session in PFCP usage reports (URR), summed over reports.", usageLabels, nil)
	usageReports  = prometheus.NewDesc("free5gc_smf_pdu_session_usage_reports_total", "PFCP usage reports received for a PDU session.", reportLabels, nil)
	usageLastSeen = prometheus.NewDesc("free5gc_smf_pdu_session_last_usage_report_timestamp_seconds", "Unix time of the last PFCP usage report for a PDU session.", reportLabels, nil)
)

type usageCollector struct{ store *usageStore }

// UsageCollector returns the Prometheus collector of the PFCP usage report totals.
func UsageCollector() prometheus.Collector { return usageCollector{sessionUsage} }

func (c usageCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- usageBytes
	ch <- usagePackets
	ch <- usageReports
	ch <- usageLastSeen
}

func (c usageCollector) Collect(ch chan<- prometheus.Metric) {
	// Don't hold the PFCP writer lock while Prometheus consumes the samples.
	c.store.mu.Lock()
	snapshot := make(map[usageKey]usageTotals, len(c.store.totals))
	for k, t := range c.store.totals {
		snapshot[k] = *t
	}
	c.store.mu.Unlock()
	for k, t := range snapshot {
		labels := []string{k.supi, k.session, k.upfNode, k.measurement}
		ch <- prometheus.MustNewConstMetric(usageBytes, prometheus.CounterValue, float64(t.ulBytes), append(labels, "uplink")...)
		ch <- prometheus.MustNewConstMetric(usageBytes, prometheus.CounterValue, float64(t.dlBytes), append(labels, "downlink")...)
		ch <- prometheus.MustNewConstMetric(usagePackets, prometheus.CounterValue, float64(t.ulPackets), append(labels, "uplink")...)
		ch <- prometheus.MustNewConstMetric(usagePackets, prometheus.CounterValue, float64(t.dlPackets), append(labels, "downlink")...)
		ch <- prometheus.MustNewConstMetric(usageReports, prometheus.CounterValue, float64(t.reports), labels...)
		ch <- prometheus.MustNewConstMetric(usageLastSeen, prometheus.GaugeValue, float64(t.lastReport.UnixNano())/1e9, labels...)
	}
}
