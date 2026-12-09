"""Tests for repository git hooks under .githooks/."""

from __future__ import annotations

import hashlib
import os
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
COMMIT_MSG_HOOK = REPO_ROOT / ".githooks" / "commit-msg"
PRE_COMMIT_HOOK = REPO_ROOT / ".githooks" / "pre-commit"
CHECKLIST_PATH = REPO_ROOT / "docs" / "design-review.md"


def _checklist_digest(checklist_file: Path = CHECKLIST_PATH) -> str:
    return hashlib.sha256(checklist_file.read_bytes()).hexdigest()[:12]


def _run_commit_msg(message: str, tmp_path: Path, cwd: Path = REPO_ROOT) -> subprocess.CompletedProcess[str]:
    msg_file = tmp_path / "COMMIT_EDITMSG"
    msg_file.write_text(message, encoding="utf-8")
    return subprocess.run(
        [str(COMMIT_MSG_HOOK), str(msg_file)],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=False,
    )


def _init_temp_git_repo(repo_dir: Path) -> None:
    subprocess.run(["git", "init", "-q"], cwd=repo_dir, check=True)
    subprocess.run(["git", "config", "user.name", "Test User"], cwd=repo_dir, check=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=repo_dir, check=True)


def test_git_hooks_exist_and_are_executable() -> None:
    for hook in (COMMIT_MSG_HOOK, PRE_COMMIT_HOOK):
        assert hook.is_file(), f"Missing hook: {hook}"
        assert os.access(hook, os.X_OK), f"Hook is not executable: {hook}"


def test_commit_msg_accepts_valid_design_signoff_digest(tmp_path: Path) -> None:
    digest = _checklist_digest()
    msg = f"docs: update architecture guide\n\nDesign-Signed-Off-By: Wyatt ({digest})\n"
    proc = _run_commit_msg(msg, tmp_path)
    assert proc.returncode == 0, proc.stderr


def test_commit_msg_rejects_missing_trailer_and_prints_expected_digest(tmp_path: Path) -> None:
    digest = _checklist_digest()
    proc = _run_commit_msg("feat: add feature without signoff\n", tmp_path)
    assert proc.returncode != 0
    assert "Design-Signed-Off-By" in proc.stderr
    assert digest in proc.stderr


def test_commit_msg_rejects_stale_digest(tmp_path: Path) -> None:
    digest = _checklist_digest()
    stale = "000000000000" if digest != "000000000000" else "ffffffffffff"
    msg = f"refactor: touch backend\n\nDesign-Signed-Off-By: Wyatt ({stale})\n"
    proc = _run_commit_msg(msg, tmp_path)
    assert proc.returncode != 0
    assert "stale" in proc.stderr
    assert digest in proc.stderr


def test_commit_msg_ignores_commented_trailer(tmp_path: Path) -> None:
    digest = _checklist_digest()
    msg = f"docs: commented signoff should fail\n\n# Design-Signed-Off-By: Wyatt ({digest})\n"
    proc = _run_commit_msg(msg, tmp_path)
    assert proc.returncode != 0


@pytest.mark.parametrize(
    "subject",
    [
        "Merge pull request #21 from cosmon-collaboration/chore/repo-harness",
        "fixup! docs: add design review checklist",
        "squash! chore: clean up imports",
        "amend! test: add edge cases",
    ],
)
def test_commit_msg_exempts_merge_and_autosquash_commits(tmp_path: Path, subject: str) -> None:
    proc = _run_commit_msg(f"{subject}\n", tmp_path)
    assert proc.returncode == 0, proc.stderr


def test_commit_msg_tracks_checklist_content_changes(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_temp_git_repo(repo)
    checklist = repo / "docs" / "design-review.md"
    checklist.parent.mkdir(parents=True)
    checklist.write_text("# Checklist vA\n", encoding="utf-8")

    digest_a = _checklist_digest(checklist)
    ok = _run_commit_msg(f"docs: initial\n\nDesign-Signed-Off-By: Alice ({digest_a})\n", tmp_path, cwd=repo)
    assert ok.returncode == 0, ok.stderr

    checklist.write_text("# Checklist vB\n", encoding="utf-8")
    digest_b = _checklist_digest(checklist)
    assert digest_a != digest_b

    stale = _run_commit_msg(f"docs: second\n\nDesign-Signed-Off-By: Alice ({digest_a})\n", tmp_path, cwd=repo)
    assert stale.returncode != 0
    assert digest_b in stale.stderr


@pytest.mark.parametrize("secret_rel", [".env", "config/production.env", ".env.local"])
def test_pre_commit_blocks_staged_credential_files(tmp_path: Path, secret_rel: str) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_temp_git_repo(repo)
    secret_path = repo / secret_rel
    secret_path.parent.mkdir(parents=True, exist_ok=True)
    secret_path.write_text("MDWF_DB_URL=mongodb://secret\n", encoding="utf-8")
    subprocess.run(["git", "add", "-f", secret_rel], cwd=repo, check=True)

    proc = subprocess.run(
        [str(PRE_COMMIT_HOOK)],
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode != 0
    assert secret_rel in proc.stderr


def test_pre_commit_allows_env_template_and_clean_staged_file(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    _init_temp_git_repo(repo)
    template_path = repo / "config" / "production.env.template"
    template_path.parent.mkdir(parents=True, exist_ok=True)
    template_path.write_text("MDWF_DB_URL=mongodb://example\n", encoding="utf-8")
    subprocess.run(["git", "add", "config/production.env.template"], cwd=repo, check=True)

    proc = subprocess.run(
        [str(PRE_COMMIT_HOOK)],
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
