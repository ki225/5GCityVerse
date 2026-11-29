# MongoDB init binary

The MongoDB chart copies `/usr/bin/tini-static` from the upstream project's
`krallin/ubuntu-tini` image into its existing `tini-volume`. The immutable manifest
is `sha256:fe681211bc1e1c55caa631a379189d728b0239a2bb580ed1c59f513dd2c28f05`
(linux/amd64). It was resolved from Docker Hub's authenticated Registry v2 endpoint
on 2026-11-14; the manifest bytes hash to that digest. Config digest:
`sha256:a45da59ab6f934f56ba4cb595ef9bd67b049b077c9b5d89b4e520a0cad3a2036`.
The retrieved image config records installation and smoke tests for both
`/usr/bin/tini` and `/usr/bin/tini-static` at build time. This is an existing donor
image, not a project build; there are no runtime build/package dependencies.

The static binary avoids coupling MongoDB's libc to the donor's Ubuntu libc.
The init command checks executable presence and runs `--version` after copying.
Existing MongoDB UID, security context, mounts, resources and command are retained.
This pin is amd64 only; other architectures need a separately verified donor.
It does not provide database replication or cross-host HA.

Upstream documentation: https://github.com/krallin/tini#using-tini and
https://github.com/krallin/tini#debian .

Offline verification on 2026-11-15 fetched and SHA-256 checked the manifest,
config and final layer (which contains the binary):
`sha256:002bb203453b42c53cdd15e7736473d073e38f2c9e31c8f17a8fecc6a5585686`.
`usr/bin/tini-static` is 804408 bytes with executable mode 0755 and SHA-256
`b766e75a5add112bba583f6a2d0c06564ba0741a39e1e48be02dae4a6d8bc0ed`.
ELF headers identify an AMD64 executable with neither PT_INTERP nor PT_DYNAMIC,
so the copied binary has no dynamic loader dependency. Downloads used direct
HTTPS with normal certificate validation after the configured proxy reset TLS.

This verifies binary contents, not MongoDB startup: execution of the donor init
and MongoDB in the target environment remains a deployment verification step.
