"""Tests for bridge_core.update (GitHub version management)."""

import os
import subprocess
import tempfile
import unittest
from unittest import mock

from bridge_core import update as update_mod


class TestParseVersion(unittest.TestCase):
    def test_compare(self):
        self.assertTrue(update_mod.parse_version("1.0.1")
                        > update_mod.parse_version("1.0.0"))
        self.assertTrue(update_mod.parse_version("1.10.0")
                        > update_mod.parse_version("1.9.9"))
        self.assertEqual(update_mod.parse_version("2.0.0"),
                         (2, 0, 0))

    def test_invalid(self):
        with self.assertRaises(ValueError):
            update_mod.parse_version("not-a-version")


class TestLocalVersion(unittest.TestCase):
    def test_reads_version_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "VERSION"), "w") as fh:
                fh.write("1.2.3\n")
            self.assertEqual(update_mod.local_version(tmp), "1.2.3")


class TestUpdateAvailable(unittest.TestCase):
    def _patch_versions(self, local, remote):
        patch_local = mock.patch.object(
            update_mod, "local_version", return_value=local)
        patch_remote = mock.patch.object(
            update_mod, "remote_version", return_value=remote)
        patch_local.start()
        patch_remote.start()
        self.addCleanup(patch_local.stop)
        self.addCleanup(patch_remote.stop)

    def test_newer_remote_is_available(self):
        self._patch_versions("1.0.0", "1.0.1")
        available, local, remote = update_mod.update_available()
        self.assertTrue(available)
        self.assertEqual((local, remote), ("1.0.0", "1.0.1"))

    def test_same_version_not_available(self):
        self._patch_versions("1.0.0", "1.0.0")
        available, _, _ = update_mod.update_available()
        self.assertFalse(available)

    def test_older_remote_not_available(self):
        self._patch_versions("1.0.1", "1.0.0")
        available, _, _ = update_mod.update_available()
        self.assertFalse(available)


class TestApplyUpdate(unittest.TestCase):
    def test_refuses_dirty_tree(self):
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(["git", "init", "-q"], cwd=tmp, check=True)
            subprocess.run(["git", "config", "user.email", "t@t"],
                           cwd=tmp, check=True)
            subprocess.run(["git", "config", "user.name", "t"],
                           cwd=tmp, check=True)
            with open(os.path.join(tmp, "VERSION"), "w") as fh:
                fh.write("1.0.0\n")
            subprocess.run(["git", "add", "."], cwd=tmp, check=True)
            subprocess.run(["git", "commit", "-qm", "init"],
                           cwd=tmp, check=True)
            # Dirty the tree.
            with open(os.path.join(tmp, "VERSION"), "a") as fh:
                fh.write("# local edit\n")
            result = update_mod.apply_update(tmp)
            self.assertFalse(result["ok"])
            self.assertIn("uncommitted", result["reason"])

    def test_clean_tree_no_remote_reports_up_to_date(self):
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(["git", "init", "-q"], cwd=tmp, check=True)
            subprocess.run(["git", "config", "user.email", "t@t"],
                           cwd=tmp, check=True)
            subprocess.run(["git", "config", "user.name", "t"],
                           cwd=tmp, check=True)
            with open(os.path.join(tmp, "VERSION"), "w") as fh:
                fh.write("1.0.0\n")
            subprocess.run(["git", "add", "."], cwd=tmp, check=True)
            subprocess.run(["git", "commit", "-qm", "init"],
                           cwd=tmp, check=True)
            # No remote configured: git pull fails, reported not ok.
            result = update_mod.apply_update(tmp)
            self.assertFalse(result["ok"])


if __name__ == "__main__":
    unittest.main()
