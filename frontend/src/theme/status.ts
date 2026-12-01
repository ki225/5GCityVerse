import { colors } from './colors'

export const statusMeta = {
  idle:      { label: '未部署', icon: '○', color: colors.zinc[600], background: colors.zinc[100] },
  // A registered UE not yet used by a scenario: ready, not missing.
  standby:   { label: '待命',   icon: '◌', color: colors.teal[700], background: colors.teal[50] },
  deploying: { label: '部署中', icon: '◐', color: colors.amber[800], background: colors.amber[50] },
  running:   { label: '運行',   icon: '●', color: colors.emerald[700], background: colors.emerald[50] },
  error:     { label: '異常',   icon: '×', color: colors.red[700], background: colors.red[50] },
  unknown:   { label: '未知',   icon: '？', color: colors.sky[800], background: colors.sky[50] },
  ended:     { label: '已結束', icon: '■', color: colors.zinc[800], background: colors.zinc[200] },
} as const

export type NetworkStatus = keyof typeof statusMeta

export const verdictMeta = {
  met: { ...statusMeta.running, icon: '✓', label: '達標' },
  notMet: { ...statusMeta.error, label: '未達標' },
  undecided: { ...statusMeta.unknown, label: '未判定' },
} as const

export function serviceVerdict(value: string | null | undefined) {
  return value === 'met' || value === 'passed' ? verdictMeta.met
    : value === 'not_met' || value === 'failed' ? verdictMeta.notMet : verdictMeta.undecided
}

const operationStates: Record<string, NetworkStatus> = {
  not_started:'idle', accepted:'deploying', queued:'deploying', compiling:'deploying', running:'deploying',
  started:'deploying', retrying:'deploying', waiting:'deploying', waiting_evidence:'deploying',
  observing:'deploying', planning:'deploying', validating:'deploying', reserving:'deploying', applying:'deploying',
  verifying:'deploying', compensating:'deploying', starting_traffic:'deploying', waiting_session_reservation:'deploying',
  waiting_native_session_binding:'deploying', waiting_traffic_admission:'deploying', waiting_observation:'deploying',
  active:'running', satisfied:'running', blocked:'error', degraded:'error', partial:'error', failed:'error',
  infeasible:'error', needs_input:'error', needs_definition:'error', traffic_admission_failed:'error', recovery_required:'error',
  completed:'ended', cancelled:'ended', compensated:'ended', succeeded:'ended', expired:'ended', finished:'ended', stopped:'ended',
}

export function operationStatus(value: string): NetworkStatus {
  return Object.prototype.hasOwnProperty.call(operationStates,value) ? operationStates[value] : 'unknown'
}

export const residentStatus = {available:'standby', allocated:'running', unavailable:'error'} as const
