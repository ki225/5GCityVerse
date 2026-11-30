# 5GCityVerse

A 5G network experimentation platform that combines smart city scenarios, an AI orchestrator and free5GC. A city scenario allocates existing simulated residents and starts their traffic, so operators can observe network behavior under different service requirements and experiment with AI-driven resource changes.

![](./src/img/demo.png)

## Features

- **Intent-driven**: users express the desired outcome as a structured city-wide demand (UE, service, traffic profile, basic or high quality, continuity) and never specify how to implement it. The concept follows [3GPP TS 28.312](https://www.etsi.org/deliver/etsi_ts/128300_128399/128312/18.03.00_60/ts_128312v180300p.pdf); the JSON contract and acceptance method are this project's own engineering design.
- **Multi-agent AI**: three domain agents (capacity and deployment, QoS policy, session continuity) discuss each decision, and a non-LLM checker verifies every candidate before it runs. Details in the [blog](docs/blog.md).
- **Digital twin**: simulated residents and positions on the city map are backed by real UE, gNB and UPF data paths, and receiver measurements reflect the network state before and after each AI action.
- **Open source base**: the core network is [free5GC](https://github.com/free5gc/free5gc), gNBs and UEs are [free-ran-ue](https://github.com/free-ran-ue/free-ran-ue), all on Kubernetes.

See also: [backend modules](backend/onprem/README.md), [API routes](backend/onprem/api/README.md), [infrastructure](infrastructure/onprem/README.md).

## Architecture

![](./src/img/architecture.png)

## Requirements

Ubuntu 24.04 with an existing Kubernetes cluster.

| Item | Requirement |
|---|---|
| Basic tools | Bash, Git |
| Python | 3.11+ with `pip` and `venv` |
| Node.js | 22.12+ with npm |
| Container | Docker with BuildKit |
| Kubernetes tools | `kubectl`, Helm 3, `crictl`, with access to the local kubelet and CRI |
| Networking | Multus with the NetworkAttachmentDefinition CRD, and the `ipvlan` and `static` CNI plugins on the node |
| Kernel | gtp5g and SCTP support, node label `cityverse.io/gtp5g-ready=true` |

## Quick start

1. **Set inputs**: create `local.mk` (git-ignored) with your source paths. Run `make help` for the variables.

```make
RAN_SOURCE = /path/to/free-ran-ue
BASE_OCI = /path/to/base.oci.tar
BASE_SHA256 = <base archive sha256>
GO_BIN = /path/to/go/bin/go
GO_MODCACHE = /path/to/go/pkg/mod
IPERF3_SOURCE = /path/to/iperf-3.21.tar.gz
WEBCONSOLE_CREDENTIALS = /path/to/webconsole-login.json
```

2. **Install dependencies**: create a venv, then run.

```bash
python3 -m venv ~/.venvs/5gcityverse-onprem && source ~/.venvs/5gcityverse-onprem/bin/activate
make deps
```

3. **Set the AI key**: copy `.env.example` to `.env`, set `OPENAI_API_KEY` and leave `OPENAI_MODEL` at `gpt-5.5`.

```bash
cp .env.example .env
```

4. **Build images**: builds the gNB/UE pair, traffic manager, SMF and AMF, imports AMF and stages the credentials file. Images that already exist are not rebuilt.

```bash
make
```

5. **Deploy and start**: renders, commissions, starts the applications and registers 20 UEs. It calls sudo itself and reads images from `~/cityverse-images` by default.

```bash
./scripts/setup.sh --yes
```

   - Each cold start prints a new `WORK` and `STATE` directory. Note `STATE`.
   - When finished, the log prints the frontend `http://127.0.0.1:5173` and backend `http://127.0.0.1:8000` URLs.
   - Stage timings go to `$WORK/setup.log`, logs to `$STATE/logs/`.

## Stop and remove

1. **End the scenario**: end any active scenario in the UI first. The script refuses to run while one is active.
2. **Remove**: stops the launcher, cleans up workloads and verifies the result. It targets the newest deployment by default.

```bash
./scripts/destroy.sh --yes
```

   - Use `--state-dir "$STATE"` to pick a deployment.
   - `--allow-active-round` is only for a round that cannot be ended from the UI.
   - Backend shutdown waits up to 420 seconds.
