"""Stop new writes when the round has no safe, authorized recovery for the observed result."""


def handoff(decision, stamp):
    action = decision.get("action")
    if not action or action == "hold":
        return None
    phase = decision["phase"]
    restoration = (decision.get("compensation") or {}).get("status")
    if phase in ("failed", "cancelled") and restoration in ("blocked", "failed"):
        code, reason = "compensation_unconfirmed", "未能確認已回復原有路徑，請核對 UE 工作階段與應用位置。"
    elif (phase in ("failed", "cancelled") and decision.get("applied") is None and restoration != "restored"
          and (decision.get("executionClaimedAt") or decision.get("failedPhase") == "execution"
               or decision.get("cancelledPhase") == "execution")):
        code, reason = "write_unconfirmed", "操作結果仍未確認，請核對元件狀態，避免重複下發。"
    elif phase == "measured" and decision.get("peerRegressions"):
        code, reason = "peer_regression", "其他服務在變更後未達原有目標，請檢查受影響的 UE。"
    elif phase == "measured" and any(m.get("metBefore") is True and m.get("metAfter") is False
                                     for row in decision.get("comparisons", {}).values() for m in row["metrics"]):
        code, reason = "target_regression", "變更後原已符合的指標未達標，請檢查接收端證據。"
    elif phase == "measured" and decision.get("measurementTimedOut") and decision.get("pendingDemandIds"):
        code, reason = "verification_timeout", "變更後仍缺少必要量測，請檢查接收端與探測資料。"
    else:
        return None
    return dict(operationId=decision["id"], action=action, at=stamp, reasonCode=code, reason=reason)
