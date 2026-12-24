"""Pinned source references for interpretation only. They never substitute for measurements or permissions."""

_SOURCES = (
    ("intent_report", "TS 28.312", "20.1.0", "4.3, 5.3.7–5.3.9", "28_series/28.312/28312-k10.zip",
     "IntentReport 提供意圖、期望與目標的履行資訊。"),
    ("traffic_case", "TR 23.801-02", "1.0.0", "A.2.2.1", "23_series/23.801-02/23801-02-100.zip",
     "智慧城市案例研究道路壅塞原因與改善方式，需有感知資料。"),
    ("agent_governance", "TR 32.801-01", "0.6.0", "7.7", "32_series/32.801-01/32801-01-060.zip",
     "研究意圖處理、能力登錄、優先順序與履行回饋。"),
)


def references(*, links=False):
    rows = []
    for key, spec, version, clause, archive, guidance in _SOURCES:
        row = dict(id=key, document=spec, version=version, clause=clause, guidance=guidance,
                   kind="specification" if spec.startswith("TS") else "study")
        if links:
            row["url"] = "https://www.3gpp.org/ftp/Specs/archive/" + archive
        rows.append(row)
    return rows
