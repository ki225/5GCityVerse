/** Preview error presentation never exposes arbitrary native/server response text. */
import { scopedLimitMessages } from '../evidence/demoPresentation'
const messages: Record<string, string> = {
  SPATIAL_RAN_UNAVAILABLE: '目前缺少可驗證的基地台觀測，暫時無法預覽；請稍後手動重試。',
  NATIVE_RECEIVER_UNAVAILABLE: '接收器啟動驗證未通過，暫時無法預覽；請確認接收器配置後手動重試。',
  PREVIEW_RUNTIME_UNAVAILABLE: '情境服務尚未就緒，暫時無法預覽；請稍後手動重試。',
  STALE_CITY_TOPOLOGY: '地圖拓樸已更新，請重新確認位置與需求後再預覽。',
  SPATIAL_SLICE_UNAVAILABLE: '目前沒有符合需求切片的基地台，請調整服務或確認切片配置。',
  SPATIAL_COVERAGE_UNAVAILABLE: '需求位置超出目前基地台的核准涵蓋範圍，請調整位置。',
  SPATIAL_CAPACITY_EXCEEDED: '目前基地台可用容量不足，請調整 UE 需求或資源配置。',
  INVALID_SERVICE_PREVIEW: '預覽回應格式無法確認，請稍後重新預覽。',
  POPULATION_NOT_INITIALIZED: '尚未建立固定城市人口，請先明確初始化。',
  POPULATION_EXHAUSTED: '可分配的 UE不足，請減少 UE 數量或先停止其他情境。',
  POPULATION_REVISION_CONFLICT: '城市人口或分配已更新，請更新人口資訊並重新預覽。',
  POPULATION_DEVICE_UNAVAILABLE: '指定 UE 目前不可分配，請更新人口資訊並重新預覽。',
}
const knownCode = (value: string): boolean => Object.prototype.hasOwnProperty.call(messages, value)
const detailCodes: Record<string, string> = {
  'Native location-bound RAN admission is not configured': 'SPATIAL_RAN_UNAVAILABLE',
  'No verified eligible native gNB is available for this demand': 'SPATIAL_RAN_UNAVAILABLE',
}
const record = (value: unknown): value is Record<string, unknown> => Boolean(value && typeof value === 'object' && !Array.isArray(value))
const diagnosticCode = (value: unknown): string | null => typeof value === 'string' && /^[A-Z][A-Z0-9_]{0,79}$/.test(value)
  && !/TOKEN|SECRET|PASSWORD|AUTHORIZATION|SUPI|IMSI/.test(value) ? value : null

export class ServicePreviewError extends Error {
  readonly retryable: boolean
  constructor(readonly httpStatus: number | null, readonly code: string | null, readonly reasonCodes: string[] = [], readonly limits?: unknown) {
    const reasons = [...new Set([code, ...reasonCodes].filter((value): value is string => Boolean(value && knownCode(value))))].slice(0, 4)
    const fallback = httpStatus === 422 || httpStatus === 400 ? '需求格式或參數無法接受，請檢查服務、位置與 SLA 設定。'
      : httpStatus === 503 ? '預覽目前暫時不可用，請稍後手動重試。'
      : '無法完成預覽，請稍後重試；若持續發生，請依狀態碼查詢診斷。'
    const diagnostics = [...(httpStatus === null ? [] : ['HTTP ' + httpStatus]), ...reasons]
    const limitDetails = scopedLimitMessages(limits)
    super((limitDetails.length ? '流量產生器限制：' + limitDetails.join('；') + '。這不代表網路容量不足。' : reasons.map(reason => messages[reason]).join(' ') || fallback) + (diagnostics.length ? '（' + diagnostics.join('；') + '）' : ''))
    this.name = 'ServicePreviewError'
    this.retryable = httpStatus === 503 || httpStatus === 502 || httpStatus === 504 || httpStatus === 429
  }
}

export async function servicePreviewResponseError(response: Response): Promise<ServicePreviewError> {
  let body: unknown
  try {
    const text = await response.text()
    if (text.length <= 16384) body = JSON.parse(text)
  } catch { /* Unknown/non-JSON response uses a fixed status-based message. */ }
  if (!record(body)) return new ServicePreviewError(response.status, null)
  const detail = body.detail
  const code = diagnosticCode(body.error) ?? (record(body.error) ? diagnosticCode(body.error.code) : null) ?? diagnosticCode(body.code) ?? (record(detail) ? diagnosticCode(detail.code) : null)
  const reasons: string[] = []
  const add = (value: unknown) => {
    const candidate = typeof value === 'string' ? diagnosticCode(value) ?? detailCodes[value] : record(value) ? diagnosticCode(value.code) : null
    if (candidate && knownCode(candidate)) reasons.push(candidate)
  }
  add(detail)
  for (const source of [body.reasons, record(detail) ? detail.reasons : null]) {
    if (Array.isArray(source)) source.slice(0, 8).forEach(add)
  }
  const limits = body.limits ?? (record(body.error) ? body.error.limits : undefined) ?? (record(detail) ? detail.limits : undefined)
  return new ServicePreviewError(response.status, code, [...new Set(reasons)].slice(0, 4), limits)
}

export function servicePreviewWarningMessage(warning: { code: string }): string {
  return knownCode(warning.code) ? messages[warning.code] : '預覽回報其他限制，請確認需求或查詢診斷。'
}

export function servicePreviewFailureMessage(cause: unknown): string {
  if (cause instanceof ServicePreviewError) return cause.message
  const name = record(cause) && typeof cause.name === 'string' ? cause.name : ''
  if (name === 'AbortError' || name === 'TimeoutError') return '預覽已中止或逾時，請手動重新預覽。'
  return '無法連線完成預覽，請確認連線後手動重試。'
}
