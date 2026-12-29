# 5GCityVerse

5GCityVerse is a testbed for evaluating how AI agents understand and make decisions about a virtual city’s 5G network.

![Intent, traffic generation, AI decisions, and results](./src/img/demo.gif)

## Architecture

![5GCityVerse agents, observability, storage, and 5G network interfaces](./src/img/architecture.png)

## Quick start

Use a single-node Ubuntu 24.04 amd64 host with [Kubernetes and networking configured](infrastructure/onprem/README.md). Run as a non-root user with sudo and Docker access. Setup uses containerd, `ctr`, `crictl`, Helm 3, `kubectl` and `/etc/kubernetes/admin.conf`. Ports 5173 and 8000 and the `free5gc-onprem` namespace must be available.

Install Python 3.11+ with venv and pip, Node.js 22.12+ with npm, Git and Make. For a published [GHCR release](backend/onprem/images/README.md#download-a-published-release), install ORAS 1.2.3+. For local builds, install the [image build tools](backend/onprem/images/README.md#build-locally).

1. From the repository root, run `cp -n .env.example .env` and set `OPENAI_API_KEY`. Save your WebConsole credentials in `~/webconsole-login.json` with nonempty `username` and `password` fields.
2. Choose an image source. Both commands install dependencies and ask for confirmation before deployment.
   - **GHCR** — Run `make setup RELEASE=sha256:…` with the full release digest supplied by the publisher.
   - **Local** — Run `make setup` to build or reuse the five verified images. Use `make images` to rebuild an outdated set.
3. Wait for `READY` (20 UEs registered), then open the [dashboard](http://127.0.0.1:5173). Keep the printed `STATE` path for cleanup.

## Run an experiment

Place UEs on the map, set their traffic, and save. Start with the service targets or describe a priority to the AI and apply its proposal. Starting the scenario lets the agent adjust UPF capacity and reconnect UEs, which can briefly interrupt service and change IP addresses. For competing traffic, identify the priority UE and the background UE to let the agent request a non-GBR limit through the PCF.

Check the AI decisions tab for measurements, actions and verification. The agent can leave the network unchanged when targets are met or evidence is insufficient.

Authenticated deployments require both `cityverse:operate` and `cityverse:approve` to start managed network changes.

## Stop and remove

End the scenario in the dashboard. Use the printed state directory and review the cleanup plan.

```bash
./scripts/destroy.sh --state-dir /var/lib/cityverse-20ue-XXXXXXXX
```

## References

- [3GPP TS 28.312 V18.3.0 (Release 18) — Intent driven management services for mobile networks](https://www.etsi.org/deliver/etsi_ts/128300_128399/128312/18.03.00_60/ts_128312v180300p.pdf)
- [AgentxGCore: Agentic AI for Next-Generation Mobile Core Network](https://arxiv.org/html/2606.00417v1)
