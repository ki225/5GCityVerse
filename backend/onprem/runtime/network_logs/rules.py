"""Rule table that turns one real network log line (AMF, free-ran-ue gNB, free-ran-ue UE) into one structured event.

Rules are ordered; the first one whose scope and pattern match wins. A rule yields (kind, level, text template, params,
imsi, needs_ue). `needs_ue` rules are dropped when the line names no UE of the round. A level of ERRO/EROR/ERROR/FATA/FATAL/
PANI that no rule matched becomes the generic `net.error` (the collector rate-limits those).

Line formats (after the kubectl timestamp, ANSI colour codes stripped):
  AMF   [INFO][AMF][Gmm][amf_ue_ngap_id:RU:5,AU:18(3GPP)][supi:SUPI:imsi-208930100000018] Handle Registration Complete
  gNB   2026/12/01 14:55:01 [INFO][GNB][RAN] N2 setup complete        (error level token is EROR)
  UE    2026/12/01 14:57:27 [INFO][UE][PDU] PDU session UE IP: 10.101.0.5
"""
import re
from dataclasses import dataclass, field

ANSI = re.compile(r'\x1b\[[0-9;]*m')
LOGGER = re.compile(r'^(?:\d{4}[-/]\d\d[-/]\d\d[T ]\d\d:\d\d:\d\d(?:\.\d+)?Z?\s*)?\[(?P<level>[A-Z]{4,5})\]'
                    r'(?P<tags>(?:\[[^\]]*\])*)\s?(?P<msg>.*)$')
IMSI = re.compile(r'imsi-\d{15}')
ERROR_LEVELS = {'ERRO', 'EROR', 'ERROR', 'FATA', 'FATAL', 'PANI', 'PANIC'}
RAW_LIMIT = 300
SCOPES = ('amf', 'gnb', 'ue')
REASONS = {'registered UE released without a PDU session': '已註冊的 UE 在建立 PDU Session 前被釋放'}  # kept for the generic rule's wording


APP_TIME = re.compile(r'^\d{4}[-/]\d\d[-/]\d\d[T ]\d\d:\d\d:\d\d(?:\.\d+)?Z?\s*')


def clean(line):
    """The line without ANSI colour codes, trailing newline or the program's own timestamp (kubectl's is kept apart)."""
    return APP_TIME.sub('', ANSI.sub('', line).strip())


@dataclass(frozen=True)
class Rule:
    scope: str
    kind: str
    level: str
    pattern: re.Pattern
    text: str
    needs_ue: bool = False
    fields: tuple = ()  # names of the regex groups copied into params


def rule(scope, kind, level, pattern, text, needs_ue=False, fields=()):
    return Rule(scope, kind, level, re.compile(pattern), text, needs_ue, tuple(fields))


# Rows marked "sample" were seen in real logs; the others follow the free5GC / free-ran-ue source and have not been observed.
RULES = (
    # ---- AMF ----
    rule('amf', 'net.ue.registered', 'ok', r'^Handle Registration Complete$', '{ue} 完成註冊(AMF)', True),  # sample
    rule('amf', 'net.ue.reg_rejected', 'error', r'(?i)\bregistration reject', '{ue} 註冊被拒絕(AMF)', True),
    rule('amf', 'net.ue.auth_failed', 'error', r'(?i)\bauthentication (?:failure|reject)', '{ue} 驗證失敗(AMF)', True),
    rule('amf', 'net.ue.pdu_established', 'ok', r'^create smContext\[pduSessionID: (?P<pduSessionId>\d+)\] Success$',
         '{ue} PDU Session 建立成功(AMF → SMF)', True, ('pduSessionId',)),  # sample
    rule('amf', 'net.ue.pdu_rejected', 'error',
         r'(?i)^(?:send )?pdu session establishment reject|^create smContext\[pduSessionID: (?P<pduSessionId>\d+)\] (?:error|fail)',
         '{ue} PDU Session 建立被拒絕', True, ('pduSessionId',)),
    rule('amf', 'net.ue.deregistered', 'info', r'^Send Deregistration Accept$', '{ue} 已取消註冊(AMF)', True),  # sample
    rule('amf', 'net.ue.released', 'info', r'^Release UE\[imsi-\d+\] Context', '{ue} 的 UE Context 已釋放(AMF)', True),  # sample
    rule('amf', 'net.ue.release_requested', 'warn', r'(?i)UE Context Release Request', '{ue} 由 gNB 要求釋放 UE Context', True),
    rule('amf', 'net.gnb.ng_setup_failed', 'error', r'(?i)ng-?setup failure', 'AMF 拒絕了 gNB 的 NG Setup'),
    # ---- gNB (free-ran-ue) ----
    rule('gnb', 'net.gnb.ng_setup', 'ok', r'^N2 setup complete$', 'gNB {node} 與 AMF 完成 NG 連線'),  # sample
    rule('gnb', 'net.ue.gnb_attached', 'info', r'^UE imsi-\d+ initialized$', '{ue} 已接入 gNB {node}', True),  # sample
    # free-ran-ue (fru-registration-v1.patch, waitPduCompletion): the gNB logs this at EROR when the AMF finishes releasing a UE
    # context that had registered but never got a PDU session. That is how a registration left over from an earlier run is
    # cleared, so it is routine bookkeeping rather than a failure; a UE that really cannot attach shows up as missing
    # ip_assigned / pdu_established events, AMF rejects, or the round verdict. Must stay above the generic rule below.
    rule('gnb', 'net.gnb.stale_ue_released', 'info', r'^Error setting up N1: registered UE released without a PDU session$',
         'gNB {node} 釋放先前殘留的 UE 連線(已註冊但未建立 PDU Session)'),
    rule('gnb', 'net.gnb.ue_setup_failed', 'warn', r'^Error setting up N1: (?P<reason>.*)$',
         'gNB {node} 接入 UE 失敗:{reasonText}', False, ('reason',)),  # sample (level token EROR)
    # ---- UE (free-ran-ue) ----
    # Expected when the UE Pod is torn down (AI re-attach, stop): the tun device closes under the reader. Must stay above the
    # generic error rule, so it is routine (info) and not an error line in the timeline.
    rule('ue', 'net.ue.tunnel_closed', 'info', r'(?i)^Error read from ue tunnel device: .*(?:bad state|closed|file already closed)',
         '{node} 的隧道介面已關閉(UE 重新附著或停止時的正常拆除)'),
    rule('ue', 'net.ue.ip_assigned', 'ok', r'^PDU session UE IP: (?P<ip>\S+)$', '{ue} 取得 IP {ip}', True, ('ip',)),  # sample
    rule('ue', 'net.ue.tunnel_up', 'info', r'^UE tunnel device setup as (?P<tun>\S+)$', '{ue} 建立隧道介面 {tun}', True, ('tun',)),  # sample
)
PANIC = re.compile(r'^(?:panic:|fatal error:)')


@dataclass
class Classified:
    kind: str
    level: str
    text: str  # template: {ue} {node} and the params
    params: dict = field(default_factory=dict)
    imsi: str | None = None
    needs_ue: bool = False
    error: bool = False


def classify(scope, line):
    """One cleaned log line (no kubectl timestamp) to a Classified event, or None when the line is routine noise."""
    parsed = LOGGER.match(line)
    if not parsed:
        return Classified('net.error', 'error', '{node} 發生嚴重錯誤:{detail}', dict(detail=line[:120]), error=True) if PANIC.match(line) else None
    msg, level = parsed['msg'], parsed['level']
    imsi = IMSI.search(line)
    imsi = imsi.group(0) if imsi else None
    for r in RULES:
        found = r.scope == scope and r.pattern.search(msg)
        if not found:
            continue
        params = {name: found.group(name) for name in r.fields if found.groupdict().get(name) is not None}
        if 'reason' in params:
            params['reasonText'] = REASONS.get(params['reason'], params['reason'])
        return Classified(r.kind, r.level, r.text, params, imsi, r.needs_ue)
    if level in ERROR_LEVELS:
        return Classified('net.error', 'error', '{node} 錯誤日誌:{detail}', dict(detail=msg[:120]), imsi, error=True)
    return None
