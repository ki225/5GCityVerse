# Google AI Studio / Gemini API adapter

地端版採 **地端應用 + Google Gemini 雲端推論**，不部署地端模型，也不需要本地 GPU。
使用 Google AI Studio 管理的 Gemini Developer API key；不是 Vertex AI / AWS Bedrock 憑證。

`gemini.py` 已提供可獨立呼叫的同步文字生成 adapter 與 CLI，只使用 Python 標準函式庫。
目前尚未接入 `backend/aws-app` 的 planner / tool loop，也尚未建立地端 HTTP/WebSocket backend。
此 adapter 不會執行生成文字中的指令或修改 Kubernetes 資源。

## 設定與呼叫

參考 `k8s/overlays/onprem/ai.env.example`。該檔是環境變數範例，不由 5G 配置產生器自動載入。
必須在執行環境設定 `GEMINI_API_KEY` 與 `GEMINI_MODEL`；模型 ID 由使用者選擇，
避免把可能停用或帳號無權存取的模型寫死。可選 `AI_PROVIDER=gemini`、timeout 和 output token limit。

```bash
# 先在 shell / 執行環境注入 GEMINI_API_KEY 與 GEMINI_MODEL。
python3 backend/adapters/google/gemini.py --prompt "請用一句話說明 5G 網路切片。"
# 或從 UTF-8 檔案讀取 prompt：
python3 backend/adapters/google/gemini.py --prompt-file /path/to/prompt.txt
```

後續 backend 的 Python 呼叫方式：

```python
from backend.adapters.google.gemini import GeminiClient

client = GeminiClient.from_env()
answer = client.generate_text(prompt, system_instruction="使用繁體中文回答。")
```

請求送往 `generativelanguage.googleapis.com:443`，key 放在 `x-goog-api-key` header。
不把 key 放在 URL、前端 bundle 或生成的 5G values。
HTTP 錯誤、連線失敗、被阻擋、截斷或空白回答均回報失敗，不偽造成功或回退到其他 provider。
目前不自動重試、不支援 streaming / function calling；後續 agent 整合需另外實作與驗證。

部署地端 backend 時，使用 Kubernetes Secret 的 `secretKeyRef` 注入 `GEMINI_API_KEY`，
並允許其對 Google API 的 HTTPS egress。backend Deployment 尚未建立，因此目前不新增無消費者的 Secret manifest。
此模式會將實際傳入的 prompt / context 送往 Google，無法在完全斷網環境執行 AI 推論。

## 測試

```bash
python3 -m unittest backend.adapters.google.test_gemini -v
```

測試使用 mock HTTP，涵蓋請求格式、環境設定、空白輸入、思考文字過濾、阻擋／截斷／錯誤回應，
以及錯誤訊息不包含 key 或 upstream body。未以真實 API key 進行連線測試。

官方契約：[generateContent API](https://ai.google.dev/api/generate-content)、
[API key 管理](https://ai.google.dev/gemini-api/docs/api-key)。
