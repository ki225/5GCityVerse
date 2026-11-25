/** No commissioned public app-qualified scenario AI verdict or scenario-lifetime
 * command is published yet. Connectivity, generic intent capabilities and model
 * fixtures cannot supply that authority. Keep draft editing/history available. */
export const scenarioAiAdmission = Object.freeze({
  status:'not_configured' as const, eligible:false as const,
  reason:'尚無正式 app-qualified 情境 AI 授權及情境生命週期命令；連線／接收流量不代表 AI 准入。',
})
