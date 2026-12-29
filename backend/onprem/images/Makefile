BUILD ?= $(HOME)/cityverse-images
PYTHON ?= python3
REGISTRY ?= ghcr.io/ki225/5gcityverse
export REGISTRY VERSION RELEASE

.PHONY: all publish pull help
all:
	$(MAKE) -C ../../.. images BUILD="$(abspath $(BUILD))"

publish pull:
	cd ../../.. && "$(PYTHON)" -m backend.onprem.images.registry $@ "$(abspath $(BUILD))"

help:
	@echo "make all                    Build five Linux/amd64 archives into $(BUILD)"
	@echo "make publish VERSION=TAG    Upload the verified archives to $(REGISTRY) with ORAS"
	@echo "make pull RELEASE=sha256:…  Download a pinned release and restore UE verification files"
	@echo "Use ORAS 1.2.3+, Python with PyYAML and Git. Building also needs Go, Docker, Skopeo and C build tools."
