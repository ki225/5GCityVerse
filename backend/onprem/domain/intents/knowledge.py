"""Local decision rules shared by agent tools and the city view."""


def decision_rules():
    return {
        "intent_report": "按個別目標檢查履行狀態。量測不足時保留待驗證狀態。",
        "traffic_case": "以近期車速與門檻判斷壅塞。僅憑車速無法確定原因。",
        "agent_governance": "依角色能力分派任務，操作前重新確認授權與量測時效。",
    }
