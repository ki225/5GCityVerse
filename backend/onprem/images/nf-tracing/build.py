"""Build instrumented free5GC v4.2.2 NFs from pinned sources on a Linux host. Never pushes or deploys.

python build.py --output DIR [--go PATH] [--binaries-only] [--source-dir TARBALL_DIR]
"""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request

HERE = Path(__file__).resolve().parent
PATCHES = HERE.parent / "patches"
SMF = HERE.parent / "smf-image"
TOOLCHAIN = "go1.26.2"  # AMF's go.mod needs it; one pin for every NF.
OFFICIAL = "free5gc/{}:v4.2.2@sha256:{}"
# nf: (source commit, codeload tar.gz SHA-256, runtime base)
NFS = {
    "nrf": ("277bdc5b6c788b8644eb3a49cec538ece4801a84",
            "a41548313bb1d0f8fde70b3dd28c488d1422c23724508f1d52fe575b638921f4",
            OFFICIAL.format("nrf", "0811f4af5038ad9fc366321cbc104910dfb09503a50d08a9184850980419e0d9")),
    "ausf": ("44dd406ad64293d19a223d6e75168120b3471d05",
             "6507f73a9a129921f346396ebacb24ca12da741b0f2b9acc310cd2c1e8760ec2",
             OFFICIAL.format("ausf", "00821ebecd3584550ea940e3afe0edf34f07ac63058477fc89748334b7c95246")),
    "udm": ("630da428ecebf3ecb02c482333914078d9af96e7",
            "b2ecffef4a28d26984fbafd80cdd6a3f55ff7ea20aed4c654b5d53524809a96c",
            OFFICIAL.format("udm", "3c0ea07415976e01352a4d6ca65d29dfb253247548e873decb6f45246da75562")),
    "udr": ("8a1d3c63be99d378806d771f086ff32f1867da99",
            "13e2f0cab00f99e25dfbb820cc474efe82f281a5ccdf13cdf4e7ab5e3be9d700",
            OFFICIAL.format("udr", "955b91fc7b5082e8732b578fb0df729ed730a8ae4c196304e03f946965a1eb85")),
    "nssf": ("08e84c3912e85bb2460eb4c3f96f590b7a8300b5",
             "ac2e61a32f40fe7e5182fe950fd89a3588b8e749c4f3b091c9807fd8df57e3af",
             OFFICIAL.format("nssf", "beea02cca34919f86b6711cc901a008701b790cfccf3fd64d712590bb646af87")),
    "upf": ("04c1ab640350f5d354d09fac82cd7b4d66c78533",
            "f3e42dfcbf66b6863a32eded94b72c80da2e7c4170f7b796222df0d0cee56bf5",
            OFFICIAL.format("upf", "a9fa3ed6683f4390922cef122dd7c67ed6fb8674340abf7df73f7f47d47a7e04")),
    "pcf": ("df6c0daacbc7fe5f610f19665e169f013eb05721",
            "38d5a5f741e9527a7652c35c30825f15f4e43aab18420c2669ab26c93966e480",
            OFFICIAL.format("pcf", "b6208c82a02917cb6d620336d1245c00d875254e2c9bd28416c2e250a43453a4")),
    "smf": ("2232d2992f204207e58830ac8ee55bf0cd832f92",
            "d6b5dbe392b6aa44dac1213aab1487d74844f90d60c23b757723b337fade33ad",
            "gcr.io/distroless/static-debian12:nonroot@sha256:"
            "afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab"),
    "amf": ("d2020abc0a0853907ffe635ae4d1749400f07b0f",
            "d18f8039887ba9e6e467d93d56bfb4ff2d65a2b50ef6c9d31e3d195ecc68f92c",
            OFFICIAL.format("amf", "6412b1a8b3884090890a3701ba7e1e70734c81be3a5f7b425de1050184313bf5")),
}
TAGS = {"smf": "managed-session-qos", "amf": "d2020abc-cas-membership-v1-oam-array"}
# Opt-in dynamic PCC pair, written as managed-<nf>.tar.
PCC_TAGS = {"amf": "d2020abc-cas-membership-v1-oam-array-n1-id", "pcf": "dynamic-pcc"}
AMF_PATCHES = {
    "stale-context-map": "34ccdeebf197727bd7246de084836a8cf149c088ae950e13f94598c718cc45e4",
    "membership-v1": "ccf99b8d3b1ee46783572e5166801014dadcf377bbdd281590ad2982a906f1f4",
    "oam-empty-array": "7ce029ddc1696d303cf30a5967094915dd1690f4b2470481e5cbb587e835b456",
    "create-sm-context": "bfdc6dd10622af7ac700cc846ad273b4219f484dc5638281976faed321ae803e",
}


def lf(path):
    # CRLF checkouts must still apply to the LF upstream sources.
    return path.read_bytes().replace(b"\r\n", b"\n")


def prepare(nf, pcc, source, go, env):
    """Apply the managed patches in the same order as the existing image recipes."""
    def apply(*patches):
        for patch in patches:
            subprocess.run(["git", "apply", "-"], cwd=source, env=env, input=lf(patch), check=True)

    if nf == "ausf":
        # Preserves baseline cityverse/ausf:44dd406a-nrf-id-0926b51e: a PUT updating an existing
        # registration returns 200 without Location, so keep the request's UUID across pod restarts.
        service = source / "internal/sbi/consumer/nrf_service.go"
        code, update = service.read_text(), 'if res.Location == "" {'
        if code.count(update) != 1:
            raise ValueError("AUSF registration handler changed")
        service.write_text(code.replace(update, update + "\n\t\t\tretrieveNfInstanceID = ausfContext.NfId"))
    elif nf == "pcf" and pcc:
        apply(HERE.parent / "pcf-pcc-image/dynamic-pcc.patch")
    elif nf == "amf":
        for name, checksum in AMF_PATCHES.items():
            if name == "create-sm-context" and not pcc:
                continue
            patch = PATCHES / f"amf-{name}.patch"
            if hashlib.sha256(lf(patch)).hexdigest() != checksum:
                raise ValueError(f"AMF patch checksum mismatch: {name}")
            apply(patch)
        # The pinned AMF uses the renamed OpenAPI enum in the stale-context regression check.
        fixture = source / "internal/gmm/common/cityverse_stale_remove_test.go"
        fixture.write_text(fixture.read_text().replace("AccessType__3_GPP_ACCESS", "AccessType_3_GPP_ACCESS"))
        if pcc:
            handler = source / "internal/gmm/handler.go"
            code, wrong = handler.read_bytes(), b'ContentId: "N1SmMsg",'
            if code.count(wrong) != 1:
                raise ValueError("Expected exactly one N1SmMsg Content-ID reference")
            handler.write_bytes(code.replace(wrong, b'ContentId: "N1Msg",'))
    elif nf == "smf":
        apply(*(SMF / f"patches/{name}.patch" for name in
                ("onprem-deployed-baseline", "session-qer-actuator", "no-operation-token",
                 "session-ambr-authorization")))
        go("get", "golang.org/x/crypto@v0.52.0", "golang.org/x/net@v0.55.0")
        apply(SMF / "patches/path-cache-concurrency.patch")
        gofmt = Path(go("env", "GOROOT", capture=True).decode().strip()) / "bin/gofmt"
        subprocess.run([str(gofmt), "-w", "internal/context/user_plane_information.go",
                        "internal/context/user_plane_path_concurrency_test.go"], cwd=source, check=True)
        for pattern, target in (("context/*.go", "internal/context"),
                                ("processor/*.go", "internal/sbi/processor"), ("*.go", "internal/sbi")):
            for file in (SMF / "managed").glob(pattern):
                (source / target / file.name).write_bytes(lf(file))
        apply(*(SMF / f"patches/{name}.patch" for name in
                ("managed-qos", "direct-session-selection", "dynamic-pcc")))


def build(nf, pcc, args, stage):
    name = f"managed-{nf}" if pcc else nf
    commit, checksum, _ = NFS[nf]
    repository = "go-upf" if nf == "upf" else nf
    if args.source_dir:
        data = (args.source_dir / f"{nf}.tar.gz").read_bytes()
    else:
        url = f"https://codeload.github.com/free5gc/{repository}/tar.gz/{commit}"
        with urllib.request.urlopen(url, timeout=300) as response:
            data = response.read()
    if hashlib.sha256(data).hexdigest() != checksum:
        raise ValueError(f"{nf}: source archive SHA-256 mismatch")
    with tarfile.open(fileobj=io.BytesIO(data)) as archive:
        epoch = int(archive.getmembers()[0].mtime)  # git archive stamps the commit time
        archive.extractall(stage / "unpack", filter="data")
    source = stage / "src"
    next((stage / "unpack").iterdir()).rename(source)

    env = dict(os.environ, CGO_ENABLED="0", GOOS="linux", GOARCH="amd64", GOAMD64="v1",
               GOFLAGS="", GOWORK="off", GOTOOLCHAIN=TOOLCHAIN,
               GIT_CEILING_DIRECTORIES=str(stage))  # keeps git apply out of any enclosing repo

    def go(*argv, capture=False):
        go_env = dict(env, CGO_ENABLED="1") if "-race" in argv else env
        return subprocess.run([args.go, *argv], cwd=source, env=go_env, check=True,
                              stdout=subprocess.PIPE if capture else None).stdout

    prepare(nf, pcc, source, go, env)
    go("mod", "download")
    go("mod", "verify")
    instrument = [sys.executable, str(HERE / "instrument.py"), nf, str(source)]
    (stage / "nftrace").symlink_to(HERE, target_is_directory=True)
    edits = ["-require=cityverse.local/nftrace@v0.0.0", "-replace=cityverse.local/nftrace=../nftrace"]
    if nf != "upf":
        module = json.loads(go("mod", "download", "-json", "github.com/free5gc/openapi", capture=True))
        openapi = stage / "openapi"
        shutil.copytree(module["Dir"], openapi)
        subprocess.run(["chmod", "-R", "u+w", str(openapi)], check=True)  # module cache is read-only
        instrument.append(str(openapi))
        # Relative, so the random staging path does not end up in the binary.
        edits.append("-replace=github.com/free5gc/openapi=../openapi")
    subprocess.run(instrument, env=env, check=True)
    go("mod", "edit", *edits)
    # Keep the managed images' existing release checks. Several SMF packages bind port 8805.
    checks = ("test", "-mod=mod", "-p", "1", "-count=1", "-timeout=180s")
    if nf == "smf":
        go(*checks, "-race", "-run", "^TestConcurrentDefaultPathCache$", "./internal/context")
        go(*checks, "./internal/context", "./internal/pfcp/message", "./internal/sbi/...")
    elif nf == "amf":
        go(*checks, "-race", "-run", "TestMembership|TestCityverse",
           "./internal/context", "./internal/gmm/common", "./internal/sbi")
        go(*checks, "-run", "^TestOAMRegisteredUEContextJSONShape$", "./internal/sbi/processor")
        go(*checks, "./internal/sbi/consumer", "./internal/context", "./internal/gmm/common",
           "./pkg/factory", "./internal/ngap")
    elif nf == "pcf" and pcc:
        go(*checks, "./internal/...")

    version, revision = (("upstream-d2020abc-cityverse-cas", commit + "+cas34ccdeeb") if nf == "amf"
                         else ("v4.2.2-cityverse-otel", commit))
    stamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))
    stamps = dict(VERSION=version, COMMIT_HASH=revision, COMMIT_TIME=stamp, BUILD_TIME=stamp)
    ldflags = "-s -w -buildid= " + " ".join(
        f"-X github.com/free5gc/util/version.{key}={value}" for key, value in stamps.items())
    binary = args.output / "bin" / name
    go("build", "-mod=mod", "-trimpath", "-buildvcs=false", f"-ldflags={ldflags}", "-o", str(binary), "./cmd")
    binary.chmod(0o755)
    os.utime(binary, (epoch, epoch))
    if not args.binaries_only:
        package(nf, pcc, args.output, stage)


def package(nf, pcc, output, stage):
    name = f"managed-{nf}" if pcc else nf
    commit, _, base = NFS[nf]
    repository = "go-upf" if nf == "upf" else nf
    binary = output / "bin" / name
    epoch = int(binary.stat().st_mtime)
    context = stage / "context"
    context.mkdir()
    shutil.copy2(binary, context / nf)
    dockerfile = (f"FROM {base}\n"
                  f"COPY {nf} /free5gc/{nf}\n"
                  f'LABEL org.opencontainers.image.source="https://github.com/free5gc/{repository}" '
                  f'org.opencontainers.image.revision="{commit}" io.cityverse.nftrace="{nf}/v1"\n')
    if nf == "amf":
        dockerfile += 'LABEL io.cityverse.amf.membership="cityverse.amf-membership/v1"\n'
    if nf == "pcf" and pcc:
        dockerfile += 'LABEL io.cityverse.pcf.patch-revision="dynamic-pcc-v1"\n'
    if nf == "smf":  # distroless has none of the official image's runtime settings
        dockerfile += ('WORKDIR /free5gc\nENV F5GC_MODULE=smf\n'
                       'VOLUME ["/free5gc/cert", "/free5gc/config"]\nENTRYPOINT ["/free5gc/smf"]\n')
    tag = f"docker.io/cityverse/{nf}:{(PCC_TAGS if pcc else TAGS).get(nf, 'otel-v1')}"
    subprocess.run(["docker", "build", "--platform=linux/amd64", "--provenance=false", "--tag", tag,
                    "--file", "-", str(context)], input=dockerfile.encode(),
                   env=dict(os.environ, SOURCE_DATE_EPOCH=str(epoch)), check=True)
    subprocess.run(["docker", "save", "--output", str(output / f"{name}.tar"), tag], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--go", default="go")
    parser.add_argument("--binaries-only", action="store_true")
    parser.add_argument("--source-dir", type=Path, help="Directory of <nf>.tar.gz codeload archives")
    args = parser.parse_args()
    go = shutil.which(args.go)
    if not go:
        parser.error("Go executable not found: " + args.go)
    args.go = os.path.abspath(go)
    args.output = args.output.resolve()
    (args.output / "bin").mkdir(parents=True, exist_ok=True)
    for nf, pcc in [(nf, False) for nf in NFS] + [(nf, True) for nf in PCC_TAGS]:
        print(f"== {nf}{' (dynamic PCC)' if pcc else ''}", flush=True)
        with tempfile.TemporaryDirectory(prefix=f"nf-{nf}-") as stage:
            build(nf, pcc, args, Path(stage).resolve())


if __name__ == "__main__":
    main()
