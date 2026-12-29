# Build the images for 5GCityVerse

The on-prem deployment uses five custom Linux/amd64 images. AMF, SMF and PCF use free5GC v4.3.1. The gNB and UE share one Free-RAN-UE image. Traffic Manager generates and measures traffic.

## Build locally

1. Install Make, Git, Python 3.11+ with venv and pip, Go 1.21+, Docker with Buildx, Skopeo, curl, build-essential, Autotools, libtool, patch and file.
2. Run `make images` at the repository root or `make all` in this directory. The build fetches pinned sources and Go 1.25.5, verifies the images and saves them in `~/cityverse-images/`.
3. Follow the [quick start](../../../README.md#quick-start) to deploy. Run `make images` again after changing a recipe.

## Download a published release

Install Make, Git, Python 3 with PyYAML and ORAS CLI 1.2.3 or later. For private packages, sign in with `oras login ghcr.io` first.

If a release digest is available, run `make pull RELEASE=sha256:<release-digest>` with the digest provided by the publisher. This downloads all five images and reconstructs the UE verification files from GitHub and the local patches. Then follow the [quick start](../../../README.md#quick-start). No Go compiler or Docker build is needed for this path.

## Publish a release

After testing the build, sign in with `oras login ghcr.io` and run `make publish VERSION=<version>`. This uploads the five images and a release manifest to `ghcr.io/ki225/5gcityverse`. Share the printed `make pull` command.
