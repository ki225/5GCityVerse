"""Local decision rules and related 3GPP clauses."""


def standards():
    return {
        "intent_report": "3GPP TS 28.312 V20.1.0 §4.3, §§5.3.7–5.3.9",
        "traffic_case": "3GPP TR 23.801-02 V1.0.0 §A.2.2.1",
        "agent_governance": "3GPP TR 32.801-01 V0.6.0 §7.7",
    }


def decision_rules():
    return {
        "intent_report": "按個別目標檢查履行狀態。量測不足時保留待驗證狀態。",
        "traffic_case": "以近期車速與門檻判斷壅塞。僅憑車速無法確定原因。",
        "agent_governance": "依角色能力分派任務，操作前重新確認授權與量測時效。",
    }
