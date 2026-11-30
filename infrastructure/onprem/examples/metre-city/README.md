# 公尺制範例(零 UE)

明確選用的非實際部署範例,沒有任何東西會自動選到它。`city.json` 是唯一入口,可重用的 profile 檔提供容量、核心與服務宣告、傳輸與應用政策,不含內嵌憑證。

| 項目 | 值 |
|---|---|
| 城市範圍 | 24,000 × 24,000 m |
| Central | (12,000, 12,000) m |
| CPU 上限 | 2300m |
| UE 名冊 | 空(`count=0`),只含基礎設施,不代表所有 UE 註冊成功 |
| gNB / UE 配對 | 以 digest 釘選,延後 PDU 模式,gNB 完成逾時 30 秒 |
| N3 延遲 | 單向宣告,選定 gNB 為 4.748 ms;移動 Central 不會重算,延遲不是實測 QoS |

所有數量、座標與邊界都來自輸入,不是編譯器常數。名冊刻意留空,請勿用產生或猜測的 SUPI 與憑證。

## 渲染

1. **渲染**:在 Ubuntu、repo 根目錄,指定專案的 Python。

```bash
CITYVERSE_PYTHON=/absolute/path/to/project-venv/bin/python \
  bash infrastructure/onprem/scripts/render.sh \
  --city infrastructure/onprem/examples/metre-city/city.json \
  --hostname example-node --output /new/output/directory
```

2. **離線驗證後處理器**:設定 `CITYVERSE_GNB_ARTIFACT_DIR`(`build-images.py build ue` 的建置目錄)與 `CITYVERSE_CITY_INPUTS_FILE`([輸入清單](../../city_compiler/reference/INPUTS.md),指向此 `city.json` 與渲染使用的 overlay,即 `value.yaml` 並把 `CITYVERSE_LOCAL_HOSTNAME` 換成 `example-node`),`CITYVERSE_PYTHON` 與渲染相同。

```bash
env -u CITYVERSE_OFFLINE_PREVIEW helm template cityverse \
  /new/output/directory/cityverse-onprem-0.2.0.tgz -n free5gc-onprem \
  -f /new/output/directory/values-01.yaml \
  --post-renderer infrastructure/onprem/scripts/post-render.sh
```

3. **看驗證狀態**:輸出 JSON 狀態 `offline_pair_capability_verified`。

```bash
python3 infrastructure/onprem/scripts/validate-virtual-sites.py \
  /new/output/directory/runtime.yaml --require-deployable
```

以上指令不連線 Kubernetes,也不執行 UE 註冊。
