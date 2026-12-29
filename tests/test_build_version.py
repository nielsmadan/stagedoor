import os
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest

from stagedoor import __version__, build_version

COMMIT = "3fbc43d59d061234567890abcdef1234567890ab"
COMMIT_SHA256 = "3fbc43d59d061234567890abcdef1234567890ab1234567890abcdef12345678"
REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.mark.parametrize(
    ("archive_text", "expected"),
    [
        ("commit=$Format:%H$\nrefs=$Format:%D$\n", "0.2.0"),
        (f"commit={COMMIT}\nrefs=\n", "0.2.0+3fbc43d59d06"),
        (f"commit={COMMIT}\nrefs=HEAD -> main, origin/main\n", "0.2.0+3fbc43d59d06"),
        (f"commit={COMMIT_SHA256}\nrefs=\n", "0.2.0+3fbc43d59d06"),
        (f"commit={COMMIT}\nrefs=tag: v0.2.0\n", "0.2.0"),
        (f"commit={COMMIT}\nrefs=HEAD -> main, tag: v0.2.0, origin/main\n", "0.2.0"),
        (f"commit={COMMIT}\nrefs=HEAD, tag: v0.2.0\n", "0.2.0"),
        (f"commit={COMMIT}\nrefs=tag: other, tag: v0.2.0\n", "0.2.0"),
        (f"commit={COMMIT}\nrefs=tag: v0.1.0\n", "0.2.0+3fbc43d59d06"),
        (f"commit={COMMIT}\nrefs=tag: v0.2.0-rc1\n", "0.2.0+3fbc43d59d06"),
        (f"commit={COMMIT}\nrefs=tag: release\n", "0.2.0+3fbc43d59d06"),
        (f"commit={COMMIT}\nrefs=HEAD -> v0.2.0\n", "0.2.0+3fbc43d59d06"),
        (f"commit={COMMIT}\nrefs=tag: my-v0.2.0\n", "0.2.0+3fbc43d59d06"),
        (None, "0.2.0"),
        ("", "0.2.0"),
        ("garbage\n", "0.2.0"),
        (f"commit={COMMIT}\n", "0.2.0"),
        ("refs=tag: v0.2.0\n", "0.2.0"),
        (f"commit={COMMIT}\ncommit={COMMIT}\nrefs=\n", "0.2.0"),
        (f"commit={COMMIT}\nrefs=\nrefs=\n", "0.2.0"),
        (f"commit={COMMIT}\nrefs=\nextra=1\n", "0.2.0"),
        ("commit=not-a-hex-sha\nrefs=\n", "0.2.0"),
        (f"commit={COMMIT.upper()}\nrefs=\n", "0.2.0"),
        (f"commit={COMMIT[:39]}\nrefs=\n", "0.2.0"),
        (f"commit={COMMIT}a\nrefs=\n", "0.2.0"),
        (f"commit={COMMIT}\nrefs=$Format:%D$\n", "0.2.0"),
    ],
)
def test_format_cli_version(archive_text: str | None, expected: str) -> None:
    assert build_version.format_cli_version("0.2.0", archive_text) == expected


def test_cli_version_matches_packaged_metadata() -> None:
    expected = build_version.format_cli_version(__version__, build_version._read_archive_metadata())
    assert build_version.cli_version() == expected


@pytest.mark.parametrize(
    "error",
    [
        FileNotFoundError("missing"),
        OSError("unreadable"),
        UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid"),
    ],
)
def test_cli_version_falls_back_on_read_error(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    class BrokenResource:
        def joinpath(self, name: str) -> "BrokenResource":
            assert name == build_version.ARCHIVE_METADATA_FILE
            return self

        def read_text(self, *, encoding: str) -> str:
            raise error

    monkeypatch.setattr(build_version, "files", lambda pkg: BrokenResource())
    assert build_version.cli_version("0.2.0") == "0.2.0"


def _run(cmd: list[str], *, cwd: Path, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, cwd=cwd, env=env, check=True, text=True, capture_output=True)


def _isolated_env(tmp_path: Path, *, pythonpath: Path | None = None) -> dict[str, str]:
    home = tmp_path / "home"
    xdg_config = tmp_path / "xdg-config"
    xdg_state = tmp_path / "xdg-state"
    for directory in (home, xdg_config, xdg_state):
        directory.mkdir(parents=True, exist_ok=True)
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(xdg_config),
        "XDG_STATE_HOME": str(xdg_state),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_AUTHOR_NAME": "Test Author",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test Committer",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }
    if pythonpath is not None:
        env["PYTHONPATH"] = str(pythonpath)
    return env


def _assert_source_tree_version(
    case_dir: Path, src_root: Path, *, expected_cli_version: str
) -> None:
    runtime_env = _isolated_env(case_dir / "runtime", pythonpath=src_root)
    reported = _run(
        [sys.executable, "-m", "stagedoor", "--version"],
        cwd=case_dir,
        env=runtime_env,
    ).stdout
    assert reported == f"stagedoor {expected_cli_version}\n"
    pkg_version = _run(
        [sys.executable, "-c", "import stagedoor; print(stagedoor.__version__)"],
        cwd=case_dir,
        env=runtime_env,
    ).stdout
    assert pkg_version == f"{__version__}\n"


def _archive_and_assert(
    repo: Path,
    case_dir: Path,
    *,
    ref: str,
    git_env: dict[str, str],
    expected_cli_version: str,
) -> None:
    archive_tar = case_dir / "source.tar"
    _run(
        [
            "git",
            "archive",
            "--format=tar",
            "--prefix=stagedoor-src/",
            "-o",
            str(archive_tar),
            ref,
        ],
        cwd=repo,
        env=git_env,
    )
    with tarfile.open(archive_tar) as tar:
        tar.extractall(case_dir, filter="data")
    _assert_source_tree_version(
        case_dir,
        case_dir / "stagedoor-src" / "src",
        expected_cli_version=expected_cli_version,
    )


def test_git_archive_export_subst_versions(tmp_path: Path) -> None:
    if shutil.which("git") is None:
        pytest.skip("git is required for archive fixture test")
    git_env = _isolated_env(tmp_path)

    repo = tmp_path / "repo"
    repo.mkdir()
    shutil.copy2(REPO_ROOT / ".gitattributes", repo / ".gitattributes")
    shutil.copytree(REPO_ROOT / "src", repo / "src")
    (repo / "src" / "stagedoor" / build_version.ARCHIVE_METADATA_FILE).write_text(
        "commit=$Format:%H$\nrefs=$Format:%D$\n",
        encoding="utf-8",
    )

    _run(["git", "init", "-b", "main"], cwd=repo, env=git_env)
    _run(["git", "config", "commit.gpgsign", "false"], cwd=repo, env=git_env)
    _run(["git", "config", "tag.gpgsign", "false"], cwd=repo, env=git_env)
    _run(["git", "add", "."], cwd=repo, env=git_env)
    _run(["git", "commit", "-m", "initial"], cwd=repo, env=git_env)
    commit = _run(["git", "rev-parse", "HEAD"], cwd=repo, env=git_env).stdout.strip()
    expected_suffixed = f"{__version__}+{commit[:12]}"

    checkout_dir = tmp_path / "checkout"
    checkout_dir.mkdir()
    _assert_source_tree_version(checkout_dir, repo / "src", expected_cli_version=__version__)

    untagged_dir = tmp_path / "untagged"
    untagged_dir.mkdir()
    _archive_and_assert(
        repo, untagged_dir, ref="HEAD", git_env=git_env, expected_cli_version=expected_suffixed
    )

    _run(["git", "tag", "unrelated-tag"], cwd=repo, env=git_env)
    _run(["git", "tag", "v0.0.1"], cwd=repo, env=git_env)
    unrelated_dir = tmp_path / "unrelated-tag"
    unrelated_dir.mkdir()
    _archive_and_assert(
        repo, unrelated_dir, ref="HEAD", git_env=git_env, expected_cli_version=expected_suffixed
    )

    release_tag = f"v{__version__}"
    _run(["git", "tag", "-a", release_tag, "-m", f"release {__version__}"], cwd=repo, env=git_env)
    release_dir = tmp_path / "release-tag"
    release_dir.mkdir()
    _archive_and_assert(
        repo, release_dir, ref=release_tag, git_env=git_env, expected_cli_version=__version__
    )
