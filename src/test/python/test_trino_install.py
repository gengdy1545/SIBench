"""Trust-boundary checks for the offline Trino deployment installer."""
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import zipfile

ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location("trino_install", ROOT / "scripts/install_trino.py")
INSTALLER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(INSTALLER)


class TrinoInstallTest(unittest.TestCase):
    def fixture(self, members, checksum):
        """A connector build, a distribution holding members and a checksum file holding checksum.

        The literal <sha1> in checksum becomes the distribution's actual SHA-1, so each case states
        only what the checksum file itself contains. Returns the fixture root, the installer's
        arguments and the distribution's SHA-1.
        """
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        build = root / "build"
        (build / "artifacts").mkdir(parents=True)
        plugin = build / "artifacts/connector.zip"
        with zipfile.ZipFile(plugin, "w") as package:
            package.writestr("pixels/connector.jar", b"connector")
        (build / "java-build.json").write_text(json.dumps({
            "trino_version": "466", "pixels_commit": "pixels", "connector_commit": "connector",
            "pixels_patch_sha256": "patch", "connector_patch_sha256": "connector-patch",
            "files": {"artifacts/connector.zip": hashlib.sha256(plugin.read_bytes()).hexdigest()}}))
        java = root / "java"
        (java / "bin").mkdir(parents=True)
        (java / "bin/java").write_bytes(b"java")
        archive = root / "server.tar.gz"
        with tarfile.open(archive, "w:gz") as package:
            for member in members:
                entry = tarfile.TarInfo(member)
                if member.endswith("/plugin"):
                    entry.type = tarfile.DIRTYPE
                    package.addfile(entry)
                else:
                    entry.size = 8
                    package.addfile(entry, io.BytesIO(b"launcher"))
        checksum_file = root / "server.sha1"
        checksum_file.write_text(checksum.replace("<sha1>", hashlib.sha1(archive.read_bytes()).hexdigest()))
        return root, (build, archive, checksum_file, java, root / "deployed"), hashlib.sha1(archive.read_bytes()).hexdigest()

    @staticmethod
    def install(arguments, banner=b'openjdk version "23.0.2" 2025-01-21'):
        with patch.object(INSTALLER.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, banner)):
            INSTALLER.install(*arguments)

    def test_distribution_identity_and_path_escape_are_checked_before_publication(self):
        for member, checksum in [("trino-server-466/bin/launcher", "<sha1>"),
                                 ("../escape", "<sha1>"),
                                 ("trino-server-466/bin/launcher", "0" * 40)]:
            with self.subTest(member=member, checksum=checksum):
                root, arguments, sha1 = self.fixture((member, "trino-server-466/plugin"), checksum)
                destination = arguments[-1]
                if ".." in member or not checksum.startswith("<"):
                    with self.assertRaises(ValueError):
                        self.install(arguments)
                    self.assertFalse((destination / "deployment.json").exists())
                    self.assertFalse((root / "escape").exists())
                else:
                    self.install(arguments)
                    receipt = json.loads((destination / "deployment.json").read_text())
                    self.assertIn("trino-server-466/plugin/pixels/connector.jar", receipt["files"])
                    self.assertEqual(sha1, receipt["distribution_sha1"])

    def test_runtime_must_be_jdk_23_by_its_major_version(self):
        members = ("trino-server-466/bin/launcher", "trino-server-466/plugin")
        _, arguments, _ = self.fixture(members, "<sha1>")
        self.install(arguments, b'openjdk version "23" 2024-09-17')
        for banner in (b'openjdk version "17.0.23" 2025-01-21', b'openjdk version "230.1"', b'no version'):
            with self.subTest(banner=banner), self.assertRaisesRegex(ValueError, "JDK 23"):
                self.install(self.fixture(members, "<sha1>")[1], banner)

    def test_checksum_file_may_carry_the_file_name_but_only_one_sha1(self):
        members = ("trino-server-466/bin/launcher", "trino-server-466/plugin")
        _, arguments, _ = self.fixture(members, "<sha1>  trino-server-466.tar.gz")
        self.install(arguments)
        self.assertTrue((arguments[-1] / "deployment.json").is_file())
        for checksum in ("<sha1>\n" + "0" * 40, "0" * 39, "not a checksum"):
            with self.subTest(checksum=checksum), self.assertRaises(ValueError):
                self.install(self.fixture(members, checksum)[1])


if __name__ == "__main__":
    unittest.main()
