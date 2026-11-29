# City demand domain agents

The runtime roles live in `roles/`, one module per specialist:

- `roles/capacity_deployment.py`: CapacityDeploymentAgent, shared capacity and deployment options.
- `roles/qos_policy.py`: QoSPolicyAgent, per-demand quality and traffic/service relationships.
- `roles/session_continuity.py`: SessionContinuityAgent, session paths and continuity evidence.

Each module exports an immutable definition (`role`, `goal`, `backstory`, callable
`tools`, `allow_delegation=False`) and a `run(state, runtime)` entry point. The
[registry](roles/registry.py) exports the role definitions.
The model can select a specialist read tool, receive its result, and continue
to a structured assessment. Tools only inspect the same frozen city context;
they do not collect new live observations or grant native action authority.
Missing data stays unknown. Arbitrary delegation and native mutation tools are
not offered.

## Discussion workflow

`ValidatedResourcePlanner.deliberate_candidates` uses `discussion/` to exchange
assessments in a real LangGraph with three barrier-separated stages: initial,
challenge, response. Each stage uses a fixed shared transcript, even when token
reservations require lower concurrency. A model/tool continuation does not open
a new scenario decision round.

The dispatcher binds role/tool contracts, complete input digests, snapshots,
attempts, messages, tool calls and model provenance. The existing scenario receipt
retains assessments and received response identifiers across human-triggered
read-only retries. There is no second journal. Cancelling an async wait does not
prove an already-running HTTP thread or remote request was cancelled.

An independent deterministic checker evaluates each candidate and applicable
global objections. Model consensus cannot clear a failed system check. Structural
resource feasibility, predicted service feasibility and observed fulfilment are
separate; all discussion results deny mutation, including feasible ones. No
reserve, native mutation precheck, executor or automatic next scenario round is
invoked by this workflow.

The default `city-discussion-budget/v3` allows 18 model calls and 18 tool reads
within 120 seconds, with 262144 total tokens and 4096 output tokens per call.
Terminal-only turns disable parallel tool calls. Actual usage is
recorded; missing usage or exhausted budget stops with unknown. These are bounded
engineering defaults, not a validated model-performance SLO.

## Application and API boundary

The explicit single-reviewer baseline remains an offline comparison mode in the
new discussion engine. It uses the same input, role/tool contracts, budget and
checker, never a production execution fallback.

Public discussion views belong to the intent application read-model assembler,
not agent implementations. Admission, discussion, execution and fulfilment stay
separate; completed discussion is not executed or fulfilled service. Private
context and raw receipts are not public API DTOs.

## 程式入口

| 相對路徑 | 用途 |
|---|---|
| `discussion/coordinator.py` | 建立每次執行的 LangGraph，協調階段、工具續接、預算、回覆驗收及候選檢查。 |
| `discussion/model.py` | 定義模型資料契約、角色與工具視圖、候選來源綁定及請求參數。 |
| `model/model_client.py` | 讀取伺服器端模型設定，提供獨立推論入口。 |
| `model/model_tools.py` | 封裝 Responses API 傳輸、嚴格 JSON 解析及傳輸錯誤分類。 |
| `README.md` | 說明角色、討論工作流、來源追蹤、檢查與預算邊界。 |
| `roles/registry.py` | 註冊三個線上角色並提供離線比較用角色。 |
| `roles/domain_roles.py` | 定義不可變的角色資料類別與版本化角色契約。 複製執行輸入、檢查角色身分與委派設定，並限制工具派發範圍。 實作六類純讀取查詢及其工具契約，資料來源為同一份凍結決策輸入。 |
| `roles/capacity_deployment.py` | 定義容量與部署角色，評估共享資源及 UPF 佈建選項。 |
| `roles/qos_policy.py` | 定義服務品質與政策角色，檢視各需求的品質目標及流量與服務關聯。 |
| `roles/session_continuity.py` | 定義會話連續性角色，檢視現有會話狀態、UPF 綁定及故障影響範圍。 |

## OpenAI Responses API adapter

The on-prem application uses OpenAI for server-side AI inference. It does not
deploy a local model and does not require AWS credentials.

## Configuration

Set `OPENAI_API_KEY` in the backend environment. `OPENAI_MODEL` is optional and
defaults to `gpt-5.5`. Other model IDs are rejected before any API call. Optional runtime controls are:

- `OPENAI_TIMEOUT_SECONDS` (default `45`)
- `OPENAI_MAX_OUTPUT_TOKENS` (default `4096`)
- `OPENAI_MAX_RETRIES` (default `1`, maximum `3`)
- `OPENAI_RETRY_BACKOFF_SECONDS` (default `1`)

Never expose the key through a `VITE_*` variable or commit it to the repository.
Prompts and scenario context are sent to `https://api.openai.com/v1/responses`,
so AI inference requires outbound HTTPS connectivity.

## Standalone check

```powershell
$env:OPENAI_API_KEY = '<your key>'
$env:OPENAI_MODEL = 'gpt-5.5'
python -m backend.onprem.agents.model.model_client --prompt "Explain 5G network slicing in one sentence."
```
