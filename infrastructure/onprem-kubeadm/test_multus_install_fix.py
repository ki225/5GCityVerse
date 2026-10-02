import hashlib
import shlex
import shutil
import subprocess
import textwrap
import unittest

import kvm_lab


def _manifest(command=None):
    return [
        {
            "kind": "DaemonSet",
            "spec": {
                "template": {
                    "spec": {
                        "containers": [{"name": "kube-multus", "image": "snapshot", "resources": {"limits": {"cpu": "100m", "memory": "50Mi"}, "requests": {"cpu": "100m", "memory": "50Mi"}}}],
                        "initContainers": [
                            {
                                "name": "install-multus-binary",
                                "image": "snapshot",
                                "command": command or list(kvm_lab.OLD_MULTUS_INSTALLER_COMMAND),
                            }
                        ],
                    }
                }
            },
        }
    ]


class MultusInstallFixTests(unittest.TestCase):
    def test_manifest_raises_multus_memory_limit_without_changing_request(self):
        docs = _manifest()
        kvm_lab.pin_multus_manifest(docs)
        resources = docs[0]["spec"]["template"]["spec"]["containers"][0]["resources"]
        self.assertEqual(resources["limits"], {"cpu": "100m", "memory": "256Mi"})
        self.assertEqual(resources["requests"], {"cpu": "100m", "memory": "50Mi"})

    def test_manifest_transform_fails_on_unexpected_installer_shape(self):
        docs = _manifest(["sh", "-c", "true"])
        with self.assertRaisesRegex(ValueError, "unexpected Multus installer command shape"):
            kvm_lab.pin_multus_manifest(docs)

    def test_generated_command_replaces_executing_binary_atomically(self):
        if shutil.which("wsl") is None:
            self.skipTest("WSL is required for the ETXTBUSY fixture")

        docs = _manifest()
        kvm_lab.pin_multus_manifest(docs)
        command = docs[0]["spec"]["template"]["spec"]["initContainers"][0]["command"]
        self.assertEqual(command, kvm_lab.MULTUS_INSTALLER_COMMAND)

        script = textwrap.dedent(
            r"""
            set -eu
            MULTUS_COMMAND=__MULTUS_COMMAND__
            root="$(mktemp -d /mnt/d/projects/5GCityVerse/.cache/kubeadm-lab/multus-etxtbusy-test.XXXXXX)"
            pid=""
            cleanup() {
              if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
              rm -rf "$root"
            }
            trap cleanup EXIT INT TERM
            mkdir -p "$root/src" "$root/dst"
            cp /bin/sleep "$root/src/multus-shim"
            cp /bin/sleep "$root/src/passthru"
            chmod 0751 "$root/src/multus-shim"
            chmod 0755 "$root/src/passthru"
            cp -p "$root/src/multus-shim" "$root/dst/multus-shim"
            cp -p "$root/src/passthru" "$root/dst/passthru"
            "$root/dst/multus-shim" 120 &
            pid="$!"
            sleep 0.2
            set +e
            cp "$root/src/multus-shim" "$root/dst/multus-shim" 2>"$root/old.err"
            old_rc="$?"
            set -e
            test "$old_rc" -ne 0
            grep -Eiq 'text file busy|ETXTBSY' "$root/old.err"
            MULTUS_SRC_ROOT="$root/src" MULTUS_DST_ROOT="$root/dst" sh -c "$MULTUS_COMMAND"
            kill -0 "$pid"
            test "$(sha256sum "$root/src/multus-shim" | awk '{print $1}')" = "$(sha256sum "$root/dst/multus-shim" | awk '{print $1}')"
            test "$(sha256sum "$root/src/passthru" | awk '{print $1}')" = "$(sha256sum "$root/dst/passthru" | awk '{print $1}')"
            test "$(stat -c '%a' "$root/src/multus-shim")" = "$(stat -c '%a' "$root/dst/multus-shim")"
            test "$(stat -c '%a' "$root/src/passthru")" = "$(stat -c '%a' "$root/dst/passthru")"
            MULTUS_SRC_ROOT="$root/src" MULTUS_DST_ROOT="$root/dst" sh -c "$MULTUS_COMMAND"
            kill -0 "$pid"
            """
        ).replace("__MULTUS_COMMAND__", shlex.quote(command[2]))
        result = subprocess.run(
            ["wsl", "bash", "-sex"],
            capture_output=True,
            input=script.replace("\r\n", "\n").replace("\r", "").encode("utf-8"),
            timeout=30,
        )
        output = result.stdout.decode("utf-8", "replace") + result.stderr.decode("utf-8", "replace")
        self.assertEqual(result.returncode, 0, output)

        payload = command[2].encode()
        self.assertEqual(hashlib.sha256(payload).hexdigest(), hashlib.sha256(kvm_lab.MULTUS_INSTALLER_COMMAND[2].encode()).hexdigest())


if __name__ == "__main__":
    unittest.main()
