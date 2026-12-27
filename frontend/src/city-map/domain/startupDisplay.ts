import { terms } from '../../i18n/terms'
import type { NativeExecution } from '../../services/intent/cityDemandWorkspace'

type Row = NonNullable<NativeExecution['demands']>[number]
export interface ReceiverSummary {
  measured: number; total: number; mbps: number; packets: number; lostPackets: number; unknownLoss: number
  missing: Array<{ demandId: string; ueId: string; reason: string }>
}

/** Why a UE has no receiver measurement yet; never an empty cell. */
export function noMeasurementReason(row: Row): string {
  if (row.receiverMeasurementInvalid) return '量測資料異常，不計入'
  if (['blocked', 'failed', 'unknown'].includes(row.state) && row.reason) return row.reason
  if (row.pduSessionId === undefined) return '資料連線尚未建立'
  if (row.applicationReady === false) return '接收端應用尚未就緒'
  if (row.trafficRunIds?.length) return '流量已啟動，等待首筆收包量測'
  return '尚未啟動流量'
}

/** Counts demand rows, not UEs (one UE may have several); each measured row counts even if others are missing. */
export function summarizeReceivers(rows: Row[] | undefined): ReceiverSummary {
  const summary: ReceiverSummary = { measured: 0, total: rows?.length ?? 0, mbps: 0, packets: 0, lostPackets: 0, unknownLoss: 0, missing: [] }
  for (const row of rows ?? []) {
    const sample = row.receiverMeasurement
    if (!sample) { summary.missing.push({ demandId: row.demandId, ueId: row.ueId, reason: noMeasurementReason(row) }); continue }
    summary.measured += 1
    const legs=sample.downlink?[sample,sample.downlink]:[sample]
    for(const leg of legs) {
      summary.mbps += leg.receivedMbps
      summary.packets += leg.packets
      summary.lostPackets += leg.lostPackets
    }
    if(legs.some(leg=>leg.packets===0))summary.unknownLoss += 1
  }
  return summary
}

/** `live` is the current round's per-UE confirmation; `verified: null` means unknown.
 * Local display policy: its counts replace the per-demand sample counts, which poll separately and can lag. */
export function receiverSummaryText(summary: ReceiverSummary, live?: { verified: number | null; requested: number }): string {
  // 本機顯示策略（非 3GPP）：此處只計應用資料封包，與 UDP Echo 探測遺失率是不同指標。
  const readings = `合計${terms.receiverRate} ${summary.mbps.toFixed(3)} Mbps · 應用資料封包`
    + (summary.packets === 0 ? '丟包未知'
      : (summary.lostPackets === 0 ? '零丟包' : `丟包 ${summary.lostPackets.toLocaleString()}/${summary.packets.toLocaleString()} 包`)
        + (summary.unknownLoss ? `（${summary.unknownLoss} 項需求丟包未知）` : ''))
  if (!live) return summary.measured === 0 ? `接收端量測 0/${summary.total} 項需求：尚無量測`
    : `接收端量測 ${summary.measured}/${summary.total} 項需求已有量測 · ${readings}`
  const head = live.verified === null ? '接收端量測：確認狀態待更新'
    // 本機顯示策略（非 3GPP）：未列入確認可能只是量測過期，不能單憑人數判定斷線。
    : `接收端量測 ${live.verified}/${live.requested} 個 UE 已確認接收（僅計目前有效的新量測`
      + (live.verified < live.requested && summary.measured > 0 ? '，未確認不一定是斷線）' : '）')
  if (summary.measured === 0) return `${head} · 量測數值等待更新`
  return `${head}${summary.missing.length ? ' · 部分量測等待更新' : ''} · 最近量測${readings}`
}
