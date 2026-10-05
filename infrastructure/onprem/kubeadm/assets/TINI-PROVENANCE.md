# MongoDB init binary

`tini-0.19.0-bookworm-amd64` is `/usr/bin/tini` extracted from the Debian
bookworm amd64 package `tini_0.19.0-1+b3_amd64.deb`, downloaded over HTTPS from
https://deb.debian.org/debian/pool/main/t/tini/tini_0.19.0-1+b3_amd64.deb.

- Debian package SHA-256: `7d1947665fa40e55f218fefad773dc6de66458d0b39eaa292cdcadfc7c996632`
- Extracted binary SHA-256: `3a809bd78682d860096f95718e77db0d3bb6d8e93c38135036d6c5b4e857d275`
- Binary size: 27,792 bytes, amd64 Linux ELF

The extracted binary matched the previously installed `/tmp/tini` in the live
MongoDB init volume byte for byte by SHA-256 on 2026-10-04. The renderer checks
the binary hash before emitting the ConfigMap. The pinned upstream MongoDB
chart previously ran `apt-get update` and `apt-get install tini` at Pod startup;
the local renderer now copies this same binary from a ConfigMap, so MongoDB
startup does not depend on the Debian package mirror. The Debian package's
copyright and license information is available at
https://packages.debian.org/bookworm/tini.
