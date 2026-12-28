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
# Traffic manager and AMF inputs
IPERF3_SOURCE ?=
AMF_SOURCE    ?= $(BUILD)/amf-source
# Deployment
WEBCONSOLE_CREDENTIALS ?=
STATE ?=

UE_DIR      := $(BUILD)/ue
TM_ARCHIVE  := $(BUILD)/traffic-manager.oci.tar
SMF_ARCHIVE := $(BUILD)/managed-smf.tar
AMF_ARCHIVE := $(BUILD)/managed-amf.tar
AMF_TAG     := cityverse/amf:c4da2f56-membership-v1-n1-id
# Dynamic PCC: ./scripts/setup.sh --pcf-archive $(PCF_ARCHIVE) --amf-archive $(AMF_ARCHIVE)
PCF_ARCHIVE := $(BUILD)/managed-pcf.tar

.PHONY: all help deps images image-ue image-traffic image-smf image-amf image-pcc import-amf creds

all: images import-amf creds

help:
	@echo "make deps           install Python and frontend dependencies"
	@echo "make images         build ue pair, traffic manager, SMF and AMF into $(BUILD)"
	@echo "make import-amf     import the AMF archive into containerd (sudo)"
	@echo "make image-pcc      update the SMF and AMF and build $(PCF_ARCHIVE) for a QoS-capable UE pair"
	@echo "make                build images, import AMF, stage credentials; then run ./scripts/setup.sh"
	@echo "Inputs (set in local.mk): RAN_SOURCE BASE_OCI BASE_SHA256 GO_BIN GO_MODCACHE IPERF3_SOURCE WEBCONSOLE_CREDENTIALS"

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
TM_DIR := backend/onprem/traffic_manager
# batch_contracts.py supplies constants baked into the embedded worker scripts.
$(TM_ARCHIVE): $(filter-out %_test.go,$(wildcard $(TM_DIR)/*.go)) $(wildcard $(TM_DIR)/go.mod \
    $(TM_DIR)/go.sum $(TM_DIR)/Dockerfile $(TM_DIR)/*.py $(TM_DIR)/patches/*.patch \
    backend/onprem/runtime/traffic/worker.py backend/onprem/runtime/traffic/worker_process.py \
    backend/onprem/domain/scenarios/batch_contracts.py \
    backend/onprem/images/amf-upstream-image/export_oci.py)
	@[ -n "$(IPERF3_SOURCE)" ] || { echo "IPERF3_SOURCE is required"; exit 1; }
	mkdir -p "$(BUILD)"
	$(PYTHON) backend/onprem/traffic_manager/build.py --iperf3-source "$(IPERF3_SOURCE)"
	docker build --network=none --platform linux/amd64 --target udp-single-listener \
	  -t cityverse/traffic-manager:fru-v1 backend/onprem/traffic_manager
	$(PYTHON) backend/onprem/images/amf-upstream-image/export_oci.py \
	  --image cityverse/traffic-manager:fru-v1 --output "$(BUILD)/traffic-layout"
	tar -C "$(BUILD)/traffic-layout" -cf "$@" oci-layout index.json blobs

image-smf: $(SMF_ARCHIVE)
SMF_DIR := backend/onprem/images/smf-image
$(SMF_ARCHIVE): $(SMF_DIR)/Dockerfile $(SMF_DIR)/.dockerignore $(wildcard $(SMF_DIR)/patches/*.patch \
    $(SMF_DIR)/managed/*.go $(SMF_DIR)/managed/*/*.go)
	mkdir -p "$(BUILD)"
	docker build --platform linux/amd64 --provenance=false -t cityverse/smf:v4.3.1-pcc $(SMF_DIR)
	docker save -o "$@" cityverse/smf:v4.3.1-pcc

image-amf: $(AMF_ARCHIVE)
AMF_DIR := backend/onprem/images/amf-upstream-image
$(AMF_ARCHIVE): $(AMF_DIR)/Dockerfile $(AMF_DIR)/Dockerfile.dockerignore $(AMF_DIR)/prepare.py $(AMF_DIR)/build.py \
    backend/onprem/images/patches/amf-membership-v1.patch backend/onprem/images/patches/amf-create-sm-context.patch
	mkdir -p "$(BUILD)"
	[ -d "$(AMF_SOURCE)/.git" ] || git clone https://github.com/free5gc/amf.git "$(AMF_SOURCE)"
	git -C "$(AMF_SOURCE)" cat-file -e 'c4da2f5652debb645bb9c665ce58c0dd546251d5^{commit}' || git -C "$(AMF_SOURCE)" fetch origin
	rm -rf "$(BUILD)/amf-context"
	$(PYTHON) $(AMF_DIR)/prepare.py --source-repo "$(AMF_SOURCE)" --output "$(BUILD)/amf-context"
	$(PYTHON) $(AMF_DIR)/build.py --context "$(BUILD)/amf-context"
	docker save -o "$@" $(AMF_TAG)

# Phony on purpose: always rebuilds (Docker layer cache applies), so a stale archive is never reused.
image-pcc: image-smf image-amf
	mkdir -p "$(BUILD)"
	docker build --platform linux/amd64 --provenance=false -t cityverse/pcf:dynamic-pcc backend/onprem/images/pcf-pcc-image
	docker save -o "$(PCF_ARCHIVE)" cityverse/pcf:dynamic-pcc

import-amf: $(AMF_ARCHIVE)
	digest=$$(tar -xOf "$(AMF_ARCHIVE)" index.json | $(PYTHON) -c 'import json,sys; m,=json.load(sys.stdin)["manifests"]; print(m["digest"])'); \
	sudo $(PYTHON) infrastructure/onprem/scripts/import-local-image.py "$(AMF_ARCHIVE)" "docker.io/cityverse/amf@$$digest"

creds:
	@[ -n "$(WEBCONSOLE_CREDENTIALS)" ] || { echo "WEBCONSOLE_CREDENTIALS is required"; exit 1; }
	install -m 600 "$(WEBCONSOLE_CREDENTIALS)" "$(BUILD)/webconsole-login.json"
