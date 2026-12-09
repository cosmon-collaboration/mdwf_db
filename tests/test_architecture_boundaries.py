"""Architectural seam and repository hygiene checks."""

from __future__ import annotations

import ast
import re
import subprocess
from pathlib import Path
from urllib.parse import unquote

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = REPO_ROOT / "MDWFutils"
BACKENDS_DIR = PACKAGE_ROOT / "backends"

# Concrete storage driver modules must stay confined to adapter implementations
# inside MDWFutils/backends/ (excluding the abstract base interface).
DB_DRIVER_ROOTS = frozenset({"pymongo", "bson", "psycopg", "psycopg2", "sqlite3"})

REQUIRED_GOVERNANCE_FILES = (
    "AGENTS.md",
    "CONTRIBUTING.md",
    "GLOSSARY.md",
    "README.md",
    ".agents/skills/repo-prose/SKILL.md",
    ".githooks/commit-msg",
    ".githooks/pre-commit",
    "docs/design-review.md",
    "docs/core-design.md",
    "docs/format-spec.md",
    "docs/operating.md",
    "docs/TODO.txt",
    "docs/adr/0001-narrow-waist-lakehouse-and-three-tier-packs.md",
    "docs/adr/0002-off-cluster-https-hub-and-lock-free-spool.md",
)

IGNORED_DOC_DIRS = frozenset({".git", ".venv", "venv", "env", "local_test", "__pycache__", "node_modules"})
MARKDOWN_LINK_RE = re.compile(r"(?<!!)\[[^\]]+\]\(([^)]+)\)")
INLINE_CODE_RE = re.compile(r"`[^`]*`")
EXTERNAL_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*:")


def _git_is_ignored(rel_path: str) -> bool:
    """Return True if git's ignore rules match rel_path (ignoring index state)."""
    proc = subprocess.run(
        ["git", "check-ignore", "--no-index", "-q", rel_path],
        cwd=REPO_ROOT,
        check=False,
    )
    if proc.returncode not in (0, 1):
        raise RuntimeError(f"git check-ignore failed with code {proc.returncode} for {rel_path}")
    return proc.returncode == 0


def find_driver_import_violations(source: str, rel_file: str) -> list[str]:
    """Return human-readable violations for disallowed DB driver imports in source."""
    tree = ast.parse(source, filename=rel_file)
    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".", 1)[0]
                if root in DB_DRIVER_ROOTS:
                    violations.append(
                        f"{rel_file}:{node.lineno} imports '{alias.name}' outside a concrete backend adapter"
                    )
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            root = node.module.split(".", 1)[0]
            if root in DB_DRIVER_ROOTS:
                violations.append(
                    f"{rel_file}:{node.lineno} imports from '{node.module}' outside a concrete backend adapter"
                )
    return violations


def find_shell_execution_violations(source: str, rel_file: str) -> list[str]:
    """Return human-readable violations for shell=True or os.system/os.popen calls."""
    tree = ast.parse(source, filename=rel_file)
    violations: list[str] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        for kw in node.keywords:
            if kw.arg == "shell" and isinstance(kw.value, ast.Constant) and kw.value.value is True:
                violations.append(
                    f"{rel_file}:{node.lineno} passes shell=True; pass an argument sequence with shell=False instead"
                )
        if (
            isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "os"
            and node.func.attr in {"system", "popen"}
        ):
            violations.append(
                f"{rel_file}:{node.lineno} calls os.{node.func.attr}(); use subprocess.run([...], check=...) instead"
            )
    return violations


@pytest.mark.parametrize(
    "rel_path",
    [
        "AGENTS.md",
        ".agents/skills/repo-prose/SKILL.md",
        "MDWFutils/build/site.py",
        "MDWFutils/templates/build/quda_gpu.j2",
    ],
)
def test_tracked_code_and_governance_paths_are_not_gitignored(rel_path: str) -> None:
    assert not _git_is_ignored(rel_path), (
        f"'{rel_path}' is matched by .gitignore. Keep AGENTS.md/.agents tracked and "
        "anchor root '/build/' so package modules under MDWFutils/build/ stay visible to tools."
    )


@pytest.mark.parametrize(
    "rel_path",
    [
        "build/lib/MDWFutils/__init__.py",
        "dist/MDWFutils-1.0.tar.gz",
        "config/production.env",
        ".env",
    ],
)
def test_build_artifacts_and_credential_files_remain_gitignored(rel_path: str) -> None:
    assert _git_is_ignored(rel_path), (
        f"'{rel_path}' must remain ignored by .gitignore to prevent committing build outputs or credentials."
    )


def test_database_drivers_are_isolated_to_concrete_backend_adapters() -> None:
    violations: list[str] = []
    for py_file in sorted(PACKAGE_ROOT.rglob("*.py")):
        if py_file.parent == BACKENDS_DIR and py_file.name not in {"__init__.py", "base.py"}:
            continue
        rel = str(py_file.relative_to(REPO_ROOT))
        violations.extend(find_driver_import_violations(py_file.read_text(encoding="utf-8"), rel))

    assert not violations, (
        "Database driver imports leaked outside concrete MDWFutils/backends/ adapters:\n  "
        + "\n  ".join(violations)
    )


def test_package_contains_no_shell_command_execution() -> None:
    violations: list[str] = []
    for py_file in sorted(PACKAGE_ROOT.rglob("*.py")):
        rel = str(py_file.relative_to(REPO_ROOT))
        violations.extend(find_shell_execution_violations(py_file.read_text(encoding="utf-8"), rel))

    assert not violations, (
        "Shell-interpreted command execution is prohibited in MDWFutils:\n  "
        + "\n  ".join(violations)
    )


def test_single_packaging_and_pytest_config_source_of_truth() -> None:
    assert (REPO_ROOT / "pyproject.toml").is_file()
    assert (REPO_ROOT / "uv.lock").is_file()
    assert not (REPO_ROOT / "setup.py").exists(), "Consolidate package metadata in pyproject.toml instead of setup.py."
    assert not (REPO_ROOT / "pytest.ini").exists(), "Consolidate pytest config in pyproject.toml instead of pytest.ini."


def find_broken_markdown_links(content: str, md_path: Path, repo_root: Path = REPO_ROOT) -> list[str]:
    """Return human-readable violations for broken relative Markdown links in content."""
    violations: list[str] = []
    in_fence = False
    fence_marker = ""
    rel_md = md_path.relative_to(repo_root) if md_path.is_relative_to(repo_root) else md_path

    for lineno, raw_line in enumerate(content.splitlines(), start=1):
        stripped = raw_line.lstrip()
        if stripped.startswith(("```", "~~~")):
            marker = stripped[:3]
            if not in_fence:
                in_fence = True
                fence_marker = marker
            elif stripped.startswith(fence_marker):
                in_fence = False
                fence_marker = ""
            continue
        if in_fence:
            continue

        line_without_code = INLINE_CODE_RE.sub("", raw_line)
        for match in MARKDOWN_LINK_RE.finditer(line_without_code):
            raw_target = match.group(1).strip()
            if not raw_target:
                continue
            if raw_target.startswith("<") and raw_target.endswith(">"):
                raw_target = raw_target[1:-1].strip()
            else:
                raw_target = raw_target.split()[0]

            if raw_target.startswith("#") or EXTERNAL_SCHEME_RE.match(raw_target):
                continue

            path_part = unquote(raw_target.split("#", 1)[0].split("?", 1)[0])
            if not path_part:
                continue

            resolved = (md_path.parent / path_part).resolve()
            if not resolved.exists():
                violations.append(f"{rel_md}:{lineno} links to missing target '{raw_target}'")

    return violations


def _iter_repo_markdown_files() -> list[Path]:
    md_files: list[Path] = []
    for path in sorted(REPO_ROOT.rglob("*.md")):
        rel_parts = path.relative_to(REPO_ROOT).parts
        if any(part in IGNORED_DOC_DIRS for part in rel_parts):
            continue
        md_files.append(path)
    return md_files


def test_required_governance_and_spec_files_exist() -> None:
    missing = [rel for rel in REQUIRED_GOVERNANCE_FILES if not (REPO_ROOT / rel).is_file()]
    assert not missing, "Missing required repository governance/spec files:\n  " + "\n  ".join(missing)
    assert not (REPO_ROOT / "CLAUDE.md").exists(), (
        "Keep agent instructions consolidated in AGENTS.md instead of adding a separate CLAUDE.md."
    )


def test_markdown_relative_links_resolve() -> None:
    violations: list[str] = []
    for md_file in _iter_repo_markdown_files():
        violations.extend(find_broken_markdown_links(md_file.read_text(encoding="utf-8"), md_file))

    assert not violations, "Broken relative Markdown links found:\n  " + "\n  ".join(violations)


def test_ast_guard_helpers_detect_violations(tmp_path: Path) -> None:
    driver_snippet = "import pymongo\nfrom bson import ObjectId\n"
    assert len(find_driver_import_violations(driver_snippet, "sample.py")) == 2

    shell_snippet = "import os, subprocess\nsubprocess.run('ls', shell=True)\nos.system('ls')\n"
    assert len(find_shell_execution_violations(shell_snippet, "sample.py")) == 2

    sample_md = tmp_path / "docs" / "sample.md"
    sample_md.parent.mkdir(parents=True)
    (sample_md.parent / "exists.md").write_text("# Exists\n", encoding="utf-8")
    md_snippet = (
        "See [ok](exists.md#section), [ext](https://example.com), [anchor](#top), "
        "`[code](missing-in-code.md)`, and [bad](does-not-exist.md).\n"
        "```markdown\n"
        "[fenced](also-ignored.md)\n"
        "```\n"
    )
    link_violations = find_broken_markdown_links(md_snippet, sample_md, repo_root=tmp_path)
    assert len(link_violations) == 1
    assert "does-not-exist.md" in link_violations[0]
