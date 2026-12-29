# 映像補丁

| 元件 | 建置入口 | 補丁順序 |
|---|---|---|
| AMF | [prepare.py](../amf-upstream-image/prepare.py) | [amf-membership-v1](amf-membership-v1.patch)、[amf-create-sm-context](amf-create-sm-context.patch) |
| SMF | [Dockerfile](../smf-image/Dockerfile) | [session-qer-actuator](../smf-image/patches/session-qer-actuator.patch)、[dynamic-pcc](../smf-image/patches/dynamic-pcc.patch)、[usage-report-metrics](../smf-image/patches/usage-report-metrics.patch) |
| PCF | [Dockerfile](../pcf-pcc-image/Dockerfile) | [dynamic-pcc](../pcf-pcc-image/dynamic-pcc.patch) |
| Free-RAN-UE | [build.py](../fru-registration-image-v1/build.py) | 依 `PATCHES` 所列順序套用 `fru-*.patch`，同時建置 gNB 和 UE |

SMF 和 PCF 各自套用 `dynamic-pcc.patch`。SMF 的 `session-qer-actuator.patch` 提供工作階段清查、UPF 管理與 PFCP 支援。動態策略由 PCF 下發，沒有直接寫入 QER 的 HTTP 介面。

## 修改補丁

1. 匯出配方指定的上游 commit。
2. 依序套用表中位於該補丁之前的補丁。
3. 針對這個中間版本重新產生補丁，更新配方中對應的 SHA256。
4. 重新建置映像與收據，確認補丁可套用且建置期測試通過。

更換上游版本時，先確認上游已包含哪些修正，再移植仍需保留的補丁，最後更新部署使用的映像 digest。
