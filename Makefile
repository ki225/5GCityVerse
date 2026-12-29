# Build and provision the reference city on a Linux/amd64 host.
SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c

PYTHON ?= python3
VENV ?= $(HOME)/.venvs/5gcityverse-onprem
BUILD ?= $(HOME)/cityverse-images
WEBCONSOLE_CREDENTIALS ?= $(HOME)/webconsole-login.json
AMF_SOURCE ?= $(BUILD)/amf-source
UE_DIR      := $(BUILD)/ue
TM_ARCHIVE  := $(BUILD)/traffic-manager.oci.tar
SMF_ARCHIVE := $(BUILD)/managed-smf.tar
AMF_ARCHIVE := $(BUILD)/managed-amf.tar
AMF_TAG     := cityverse/amf:c4da2f56-membership-v1-n1-id
PCF_ARCHIVE := $(BUILD)/managed-pcf.tar

.PHONY: all help deps images setup setup-inputs image-ue image-traffic image-smf image-amf image-pcc

all: images

help:
	@echo "make images   Build and verify five images in $(BUILD)"
	@echo "make setup    Install dependencies, prepare images and deploy the 20-UE city"
	@echo "make setup RELEASE=sha256:...   Pull a verified GHCR release and deploy it"
	@echo "make deps     Install backend and frontend dependencies only"

$(VENV)/bin/python:
	$(PYTHON) -m venv "$(VENV)"

deps: $(VENV)/bin/python
	"$(VENV)/bin/python" -m pip install -r backend/onprem/operations/deployment/requirements.txt
	cd frontend && npm ci

images: $(VENV)/bin/python
	"$(VENV)/bin/python" -m pip install 'PyYAML>=6,<7'
	"$(VENV)/bin/python" -m backend.onprem.images.build_all "$(abspath $(BUILD))"

setup-inputs:
	@test -f .env && test -f "$(WEBCONSOLE_CREDENTIALS)" || { echo 'Configure .env and WEBCONSOLE_CREDENTIALS first (see README.md)'; exit 1; }

setup: setup-inputs deps
ifneq ($(origin RELEASE),undefined)
	$(MAKE) -C backend/onprem/images pull PYTHON="$(abspath $(VENV))/bin/python" BUILD="$(abspath $(BUILD))"
else
	"$(VENV)/bin/python" -m backend.onprem.images.build_all "$(abspath $(BUILD))" --reuse
endif
	bash scripts/setup.sh --python "$(abspath $(VENV))/bin/python" --node-bin-dir "$$(dirname "$$(command -v node)")" \
	  --gnb-artifact-dir "$(abspath $(UE_DIR))" --traffic-manager-archive "$(abspath $(TM_ARCHIVE))" \
	  --amf-archive "$(abspath $(AMF_ARCHIVE))" --smf-archive "$(abspath $(SMF_ARCHIVE))" \
	  --pcf-archive "$(abspath $(PCF_ARCHIVE))" --webconsole-credentials "$(abspath $(WEBCONSOLE_CREDENTIALS))"

image-ue: $(UE_DIR)/build-receipt.json
$(UE_DIR)/build-receipt.json:
	@for v in RAN_SOURCE BASE_OCI BASE_SHA256 GO_BIN GO_MODCACHE; do [ -n "$${!v-}" ] || { echo "$$v is required"; exit 1; }; done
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
	docker build --platform linux/amd64 --provenance=false -t cityverse/smf:v4.3.1-pcc-usage $(SMF_DIR)
	docker save -o "$@" cityverse/smf:v4.3.1-pcc-usage

image-amf: $(AMF_ARCHIVE)
AMF_DIR := backend/onprem/images/amf-upstream-image
$(AMF_ARCHIVE): $(AMF_DIR)/Dockerfile $(AMF_DIR)/Dockerfile.dockerignore $(AMF_DIR)/prepare.py $(AMF_DIR)/build.py \
    backend/onprem/images/patches/amf-membership-v1.patch backend/onprem/images/patches/amf-create-sm-context.patch
	mkdir -p "$(BUILD)"
	[ -d "$(AMF_SOURCE)/.git" ] || git clone https://github.com/free5gc/amf.git "$(AMF_SOURCE)"
	git -C "$(AMF_SOURCE)" cat-file -e 'c4da2f5652debb645bb9c665ce58c0dd546251d5^{commit}' || git -C "$(AMF_SOURCE)" fetch origin
	@test ! -e "$(BUILD)/amf-context" || { echo "Use a fresh BUILD directory"; exit 1; }
	$(PYTHON) $(AMF_DIR)/prepare.py --source-repo "$(AMF_SOURCE)" --output "$(BUILD)/amf-context"
	$(PYTHON) $(AMF_DIR)/build.py --context "$(BUILD)/amf-context"
	docker save -o "$@" $(AMF_TAG)

# Phony on purpose: always rebuilds (Docker layer cache applies), so a stale archive is never reused.
image-pcc: image-smf image-amf
	mkdir -p "$(BUILD)"
	docker build --platform linux/amd64 --provenance=false -t cityverse/pcf:dynamic-pcc backend/onprem/images/pcf-pcc-image
	docker save -o "$(PCF_ARCHIVE)" cityverse/pcf:dynamic-pcc
