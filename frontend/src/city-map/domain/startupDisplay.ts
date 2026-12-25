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

/** Per-UE: every UE that has a measurement counts, however many others are still missing one. */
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

export function receiverSummaryText(summary: ReceiverSummary): string {
  if (summary.measured === 0) return `接收端量測 0/${summary.total} 個 UE：尚無量測`
  return `接收端量測 ${summary.measured}/${summary.total} 個 UE 已有量測 · 合計${terms.receiverRate} ${summary.mbps.toFixed(3)} Mbps · `
    + (summary.packets === 0 ? '丟包未知'
      : (summary.lostPackets === 0 ? '零丟包' : `丟包 ${summary.lostPackets.toLocaleString()}/${summary.packets.toLocaleString()} 包`)
        + (summary.unknownLoss ? `（${summary.unknownLoss} 個 UE 丟包未知）` : ''))
}
