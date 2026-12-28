# One-command image builds and deployment for the 20-UE reference city.
# Run on Ubuntu from the repository root. Put inputs in local.mk or pass VAR=value.
SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c
-include local.mk

PYTHON      ?= python3
BUILD       ?= $(HOME)/cityverse-images
# gNB/UE registration pair inputs (see infrastructure/onprem/images.yaml)
RAN_SOURCE  ?=
BASE_OCI    ?=
BASE_SHA256 ?=
GO_BIN      ?=
GO_MODCACHE ?=
# Traffic manager inputs
IPERF3_SOURCE ?=
# Deployment
WEBCONSOLE_CREDENTIALS ?=
STATE ?=

UE_DIR      := $(BUILD)/ue
TM_ARCHIVE  := $(BUILD)/traffic-manager.oci.tar
NF_DIR      := $(BUILD)/nf
SMF_ARCHIVE := $(BUILD)/managed-smf.tar
AMF_ARCHIVE := $(BUILD)/amf-membership.oci.tar
AMF_TAG     := d2020abc-cas-membership-v1-oam-array
AMF_DIGEST   = $(shell sed -n 's/.*tag: $(AMF_TAG)@\(sha256:[0-9a-f]\{64\}\).*/\1/p' infrastructure/onprem/values.yaml)
# Dynamic PCC pair for ./scripts/setup.sh --pcf-archive ... --amf-archive ...
PCF_ARCHIVE     := $(BUILD)/managed-pcf.tar
PCC_AMF_ARCHIVE := $(BUILD)/managed-amf.tar
# Grafana stays on loopback. Only OTLP also listens on the local pod bridge, if present.
# The launcher detects the container by this name and label (service_launcher.py).
OBS_NAME  := cityverse-observability
OBS_IMAGE := grafana/otel-lgtm:0.44.0@sha256:9fe7517699e00adb1573b52f5c6217813b1360090629e1f115e2d9f5721a53a2
OBS_TIMEOUT ?= 600
OBS_POD_BRIDGE ?= cni0
OBS_POD_IP := $(shell if [ -d "/sys/class/net/$(OBS_POD_BRIDGE)/bridge" ]; then ip -4 -o address show dev "$(OBS_POD_BRIDGE)" scope global | awk 'NR==1 {split($$4,a,"/"); print a[1]}'; fi)
# Owner label, then every published port; works on stopped containers too.
OBS_SPEC  := docker inspect --type container -f '{{index .Config.Labels "cityverse.stack"}}{{range $$p, $$b := .HostConfig.PortBindings}}{{range $$b}} {{$$p}}={{.HostIp}}:{{.HostPort}}{{end}}{{end}}' $(OBS_NAME) 2>/dev/null
OBS_EXPECTED := observability 3000/tcp=127.0.0.1:3000 4318/tcp=127.0.0.1:4318
ifneq ($(OBS_POD_IP),)
OBS_EXPECTED += 4318/tcp=$(OBS_POD_IP):4318
endif
OBS_CURL  := curl -fsS --noproxy '*' --max-time 5

.PHONY: all help deps images image-ue image-traffic image-nf image-smf image-amf image-pcc import-amf creds observability-daemon observability-up observability-stop

all: images import-amf creds

help:
	@echo "make deps           install Python and frontend dependencies"
	@echo "make images         build ue pair, traffic manager and traced NFs into $(BUILD)"
	@echo "make image-nf       build the traced AMF SMF AUSF UDM UDR PCF NRF NSSF UPF archives into $(NF_DIR)"
	@echo "make import-amf     import the AMF archive into containerd (sudo)"
	@echo "make image-pcc      build NFs and write $(PCF_ARCHIVE) and $(PCC_AMF_ARCHIVE) for a QoS-capable UE pair"
	@echo "make                build images, import AMF, stage credentials; then run ./scripts/setup.sh"
	@echo "make observability-up    start local Grafana http://127.0.0.1:3000 + OTLP HTTP 127.0.0.1:4318 $(if $(OBS_POD_IP),and $(OBS_POD_IP):4318) before setup"
	@echo "make observability-stop  stop it; the container and its data are kept"
	@echo "Inputs (set in local.mk): RAN_SOURCE BASE_OCI BASE_SHA256 GO_BIN GO_MODCACHE IPERF3_SOURCE WEBCONSOLE_CREDENTIALS"

observability-daemon:
	@docker version >/dev/null
	@[[ $$(docker context inspect -f '{{.Endpoints.docker.Host}}') == unix://* ]] || { echo "Docker daemon is not on a local unix socket; refusing"; exit 1; }

# shortcut: an existing container keeps its image and settings; remove it by hand to apply changes here.
observability-up: observability-daemon
	@if spec="$$($(OBS_SPEC))"; then \
	  [ "$$spec" = "$(OBS_EXPECTED)" ] || { echo "$(OBS_NAME) has a different owner or port configuration; left untouched"; exit 1; }; \
	  docker start $(OBS_NAME) >/dev/null; \
	else \
	  docker run -d --name $(OBS_NAME) --label cityverse.stack=observability \
	    -p 127.0.0.1:3000:3000 -p 127.0.0.1:4318:4318 $(if $(OBS_POD_IP),-p $(OBS_POD_IP):4318:4318) \
	    -e GF_AUTH_ANONYMOUS_ENABLED=true -e GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
	    -e GF_USERS_VIEWERS_CAN_EDIT=true -e GF_SECURITY_DISABLE_INITIAL_ADMIN_CREATION=true \
	    -e GF_ANALYTICS_REPORTING_ENABLED=false -e GF_DATABASE_WAL=true \
	    $(OBS_IMAGE) >/dev/null; \
	fi
	@until $(OBS_CURL) -o /dev/null http://127.0.0.1:3000/api/health 2>/dev/null && \
	  $(OBS_CURL) -o /dev/null -H 'Content-Type: application/json' -d '{}' http://127.0.0.1:4318/v1/traces 2>/dev/null; do \
	  [ "$$(docker inspect -f '{{.State.Running}}' $(OBS_NAME))" = true ] || { echo "Container exited; see: docker logs $(OBS_NAME)"; exit 1; }; \
	  (( SECONDS < $(OBS_TIMEOUT) )) || { echo "Not ready after $(OBS_TIMEOUT)s; left running, rerun to keep waiting"; exit 1; }; \
	  echo "Waiting for Grafana and OTLP ($${SECONDS}s; first start can take minutes)"; sleep 10; \
	done
	@perms="$$($(OBS_CURL) http://127.0.0.1:3000/api/access-control/user/permissions)"; \
	  [[ $$perms != *'"datasources:create"'* ]] || { echo "Anonymous Grafana access is still Admin. To recreate (deletes stored telemetry): make observability-stop && docker rm $(OBS_NAME)"; exit 1; }; \
	  [[ $$perms == *'"datasources:explore"'* ]] || { echo "Anonymous Grafana access has no Explore; trace links will not open"; exit 1; }
	@echo "Ready: Grafana http://127.0.0.1:3000  OTLP HTTP http://127.0.0.1:4318  (restart a running backend to export)"

observability-stop: observability-daemon
	@if spec="$$($(OBS_SPEC))"; then \
	  [ "$${spec%% *}" = observability ] || { echo "$(OBS_NAME) is not ours; left untouched"; exit 1; }; \
	  docker stop $(OBS_NAME) >/dev/null; echo "Stopped $(OBS_NAME); container and data kept"; \
	else echo "No $(OBS_NAME) container; nothing to stop"; fi

deps:
	$(PYTHON) -m pip install -r backend/onprem/operations/deployment/requirements.txt
	cd frontend && npm ci

images: image-ue image-traffic image-smf image-amf

image-ue: $(UE_DIR)/build-receipt.json
$(UE_DIR)/build-receipt.json:
	@for v in RAN_SOURCE BASE_OCI BASE_SHA256 GO_BIN GO_MODCACHE; do [ -n "$${!v}" ] || { echo "$$v is required"; exit 1; }; done
	$(PYTHON) infrastructure/onprem/scripts/build-images.py build ue --apply --build-root "$(BUILD)" \
	  --input source_repo="$(RAN_SOURCE)" --input base_oci="$(BASE_OCI)" --input base_sha256="$(BASE_SHA256)" \
	  --input go="$(GO_BIN)" --input module_cache="$(GO_MODCACHE)"

image-traffic: $(TM_ARCHIVE)
$(TM_ARCHIVE):
	@[ -n "$(IPERF3_SOURCE)" ] || { echo "IPERF3_SOURCE is required"; exit 1; }
	mkdir -p "$(BUILD)"
	$(PYTHON) backend/onprem/traffic_manager/build.py --iperf3-source "$(IPERF3_SOURCE)"
	docker build --network=none --platform linux/amd64 --target udp-single-listener \
	  -t cityverse/traffic-manager:reference backend/onprem/traffic_manager
	$(PYTHON) backend/onprem/images/amf-upstream-image/export_oci.py \
	  --image cityverse/traffic-manager:reference --output "$(BUILD)/traffic-layout"
	tar -C "$(BUILD)/traffic-layout" -cf "$@" oci-layout index.json blobs

# Phony on purpose: always rebuilds, so a stale archive is never reused.
image-nf:
	$(PYTHON) backend/onprem/images/nf-tracing/build.py --output "$(NF_DIR)" --go "$(or $(GO_BIN),go)"

# Previous archive names; image-nf builds every NF, these copy the matching one.
image-smf: image-nf
	cp "$(NF_DIR)/smf.tar" "$(SMF_ARCHIVE)"

image-amf: image-nf
	cp "$(NF_DIR)/amf.tar" "$(AMF_ARCHIVE)"

image-pcc: image-smf
	cp "$(NF_DIR)/managed-pcf.tar" "$(PCF_ARCHIVE)"
	cp "$(NF_DIR)/managed-amf.tar" "$(PCC_AMF_ARCHIVE)"

import-amf: image-amf
	@[ -n "$(AMF_DIGEST)" ] || { echo "values.yaml pins no $(AMF_TAG) digest"; exit 1; }
	sudo $(PYTHON) infrastructure/onprem/scripts/import-local-image.py "$(AMF_ARCHIVE)" docker.io/cityverse/amf@$(AMF_DIGEST)

creds:
	@[ -n "$(WEBCONSOLE_CREDENTIALS)" ] || { echo "WEBCONSOLE_CREDENTIALS is required"; exit 1; }
	install -m 600 "$(WEBCONSOLE_CREDENTIALS)" "$(BUILD)/webconsole-login.json"
