"""Local-only regression tests for the bundled skill-installer script.

Run manually; these tests are not wired into CI:
    python3 -B -m unittest discover -s codex-rs/skills/tests -p 'test_*.py'
"""

import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


SCRIPTS_DIR = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "assets"
    / "samples"
    / "skill-installer"
    / "scripts"
)
INSTALLER = SCRIPTS_DIR / "install-skill-from-github.py"


class SkillInstallerSymlinkTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.repository = self.root / "repository"
        self.skill = self.repository / "skill"
        self.skill.mkdir(parents=True)
        (self.skill / "SKILL.md").write_text("Synthetic test skill\n", encoding="utf-8")
        self.destination = self.root / "installed"

    def create_symlink(self, link: Path, target: Path | str) -> None:
        try:
            link.symlink_to(target)
        except OSError as error:
            self.skipTest(f"symlinks are unavailable: {error}")

    def run_installer(self) -> subprocess.CompletedProcess[str]:
        subprocess.run(
            ["git", "init", "--initial-branch=main", str(self.repository)],
            check=True,
            capture_output=True,
            text=True,
        )
        subprocess.run(
            ["git", "-C", str(self.repository), "add", "."],
            check=True,
            capture_output=True,
            text=True,
        )
        subprocess.run(
            [
                "git",
                "-C",
                str(self.repository),
                "-c",
                "user.name=Skill Installer Test",
                "-c",
                "user.email=skill-installer@example.invalid",
                "commit",
                "-m",
                "synthetic skill fixture",
            ],
            check=True,
            capture_output=True,
            text=True,
        )

        environment = os.environ.copy()
        python_path = [str(INSTALLER.parent)]
        if environment.get("PYTHONPATH"):
            python_path.append(environment["PYTHONPATH"])
        environment.update(
            {
                "GIT_CONFIG_COUNT": "2",
                "GIT_CONFIG_KEY_0": f"url.{self.repository.as_uri()}.insteadOf",
                "GIT_CONFIG_VALUE_0": "https://github.com/synthetic/fixture.git",
                "GIT_CONFIG_KEY_1": "core.symlinks",
                "GIT_CONFIG_VALUE_1": "true",
                "GIT_TERMINAL_PROMPT": "0",
                "PYTHONPATH": os.pathsep.join(python_path),
            }
        )
        return subprocess.run(
            [
                sys.executable,
                "-B",
                str(INSTALLER),
                "--repo",
                "synthetic/fixture",
                "--path",
                "skill",
                "--method",
                "git",
                "--dest",
                str(self.destination),
            ],
            capture_output=True,
            text=True,
            check=False,
            env=environment,
        )

    def test_rejects_symlink_to_file_outside_skill(self) -> None:
        outside_file = self.root / "synthetic-secret.txt"
        outside_file.write_text("synthetic secret\n", encoding="utf-8")
        self.create_symlink(self.skill / "outside.txt", outside_file)

        result = self.run_installer()

        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Unsupported symbolic link", result.stderr)
        self.assertFalse((self.destination / "skill").exists())

    def test_installs_symlink_to_regular_file_inside_skill(self) -> None:
        (self.skill / "actual.txt").write_text(
            "safe skill contents\n", encoding="utf-8"
        )
        self.create_symlink(self.skill / "alias.txt", "actual.txt")

        result = self.run_installer()

        self.assertEqual(result.returncode, 0, result.stderr)
        installed_alias = self.destination / "skill" / "alias.txt"
        self.assertFalse(installed_alias.is_symlink())
        self.assertEqual(
            installed_alias.read_text(encoding="utf-8"), "safe skill contents\n"
        )


class SkillInstallerSecurityTests(unittest.TestCase):
    def test_github_request_rejects_non_https_schemes(self) -> None:
        spec = importlib.util.spec_from_file_location(
            "github_utils", SCRIPTS_DIR / "github_utils.py"
        )
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        for bad_url in ("http://github.com/openai/skills", "file:///etc/passwd", "https://"):
            with self.assertRaises(ValueError):
                module.github_request(bad_url, "codex-test")

    def test_build_repo_ssh_preserves_remote_format(self) -> None:
        sys.path.insert(0, str(SCRIPTS_DIR))
        try:
            spec = importlib.util.spec_from_file_location(
                "install_skill_from_github", INSTALLER
            )
            assert spec is not None and spec.loader is not None
            module = importlib.util.module_from_spec(spec)
            sys.modules["install_skill_from_github"] = module
            spec.loader.exec_module(module)
            self.assertEqual(
                module._build_repo_ssh("openai", "skills"),
                "git@github.com:openai/skills.git",
            )
        finally:
            sys.path.pop(0)
            sys.modules.pop("install_skill_from_github", None)


if __name__ == "__main__":
    unittest.main()
