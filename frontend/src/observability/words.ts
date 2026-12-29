const words: Record<string, string> = {
    idle: '閒置', queued: '排隊中', starting: '啟動中', waiting: '等待中', retrying: '重試中', active: '進行中', running: '執行中',
    rerouting: '切換路徑中', cleaning: '清理中', completed: '已結束', failed: '失敗', cancelled: '已取消', interrupted: '已中斷',
    deciding: '決策中', discussion: '討論中', discussed: '已討論', awaiting_approval: '待核准', applying: '套用中',
    applied: '已套用', improved: '已改善', hold: '維持現狀', rolled_back: '已回復', rollback_failed: '回復失敗',
    restored: '已回復', restore_failed: '回復失敗', verified: '已驗證釋放', blocked: '清理異常', pending: '待確認',
    // 需求啟動步驟（本機執行器狀態，非 3GPP）
    registered: '已註冊', placement: '配置位置中', reattach: '重新連線中', 'pdu-selection': '選擇 UPF 中', 'session-active': '連線已建立',
    'application-pod': '建立應用中', 'application-service': '建立服務中', 'application-ready': '應用已就緒',
    'latency-applied': '延遲條件已套用', 'probe-verified': '連通性已驗證', 'traffic-started': '流量已啟動', 'traffic-active': '流量傳輸中',
};
export const word = (code: string | null) => code === null ? '—' : words[code] ?? `其他（${code}）`;
