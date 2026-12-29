import math

from backend.onprem.domain.intents.quality_targets import is_loss_target, is_rate_target, is_rtt_target


def _number(value):
    return value if type(value) in (int, float) and math.isfinite(value) and value >= 0 else None


def _item(code, summary, target, **evidence):
    return dict(code=code, summary=summary, targetIds=[target["targetId"]], evidence=evidence)


def _rate(target, row, window, value):
    leg = window["sample"]
    if leg.get("direction") == "bidirectional" and target["direction"] == "DL":
        leg = leg.get("downlink") or {}
    base = dict(direction=target["direction"], receiverBps=value, thresholdBps=target["threshold"])
    offered = _number(row.get("offeredBps"))
    if offered is not None and offered < target["threshold"]:
        yield _item("offered_rate_below_target", "設定的送出速率低於目標門檻", target, offeredBps=offered, **base)
    sender = leg.get("senderInterval") or {}
    if not isinstance(sender, dict):
        sender = {}
    sent, closed = _number(sender.get("bits_per_second")), _number(sender.get("closedAt"))
    if closed is None or abs(window["closed"] - closed) > 5:
        sent = None
    if sent is not None and sent < target["threshold"]:
        yield _item("sender_rate_below_target", "傳送端實際速率低於目標門檻", target, senderBps=sent, **base)
    elif sent is not None:
        yield _item("delivery_shortfall", "傳送端速率足夠，但接收端未達標；發生位置尚無法判定", target,
                    senderBps=sent, **base)
    received = leg.get("receiverWindow" if target.get("windowMs") == 5000 else "receiverInterval") or {}
    packets, lost = _number(received.get("packets")), _number(received.get("lost_packets"))
    if packets and lost:
        yield _item("receiver_packet_loss", "接收端觀測到封包遺失", target,
                    packets=packets, lostPackets=lost, **base)


def diagnose(row, window, targets, outcomes, reasons):
    if window is None:
        return [dict(code="evidence_unavailable", summary="缺少可用的量測證據，無法診斷",
                     targetIds=[t["targetId"] for t in targets], evidence=dict(reasons=list(reasons)))]
    found = []
    for target, outcome in zip(targets, outcomes):
        if outcome["status"] == "unknown":
            found.append(_item("metric_unavailable", "此指標沒有可用的量測值", target,
                               observedAt=window["closed"]))
        if outcome["status"] != "violated":
            continue
        causes = []
        if is_rate_target(target):
            causes = list(_rate(target, row, window, outcome["value"]))
        elif is_rtt_target(target):
            causes = [_item("rtt_above_target", "往返延遲 P95 超標，端到端量測無法定位延遲發生在哪一段", target,
                            value=outcome["value"], threshold=target["threshold"], unit="ms")]
        elif is_loss_target(target):
            probe = window["probe"]
            split = {key: probe[key] for key in ("late", "unseen") if key in probe}
            if probe.get("received") == 0 and not split.get("late"):
                causes = [_item("probe_no_reply", "應用層探測在逾時內沒有收到任何回應", target,
                                sent=probe["sent"], received=0, **split)]
            elif split.get("late"):
                causes = [_item("probe_late_reply", "部分或全部探測回應超過逾時才到達，不等於封包遺失", target,
                                sent=probe["sent"], received=probe["received"], **split)]
            elif split.get("unseen"):
                causes = [_item("probe_unseen", "部分探測到截止仍未收到回應，無法判定遺失位置", target,
                                sent=probe["sent"], received=probe["received"], **split)]
        found.extend(causes or [_item("cause_unknown", "指標未達標，現有證據無法判定原因", target,
                                      value=outcome["value"], threshold=target["threshold"],
                                      unit=target["unit"])])
    for item in found:
        item["evidence"].setdefault("observedAt", window["closed"])
    return found
