# Pre-Commit Design Review Checklist

Review this checklist before signing off a commit.
When repository git hooks are enabled (`git config core.hooksPath .githooks`), `.githooks/commit-msg` verifies that your commit message includes a `Design-Signed-Off-By:` trailer carrying the current 12-character SHA-256 digest of this file.

## Checklist

1. **Architectural boundaries hold:** Concrete database drivers (`pymongo`, `bson`, `psycopg`, `sqlite3`) remain confined to concrete adapters under `MDWFutils/backends/`. No `shell=True`, `os.system()`, or `os.popen()` calls exist in `MDWFutils/`.
2. **Canonical terminology and prose rules hold:** New docs and identifiers match `GLOSSARY.md` and `.agents/skills/repo-prose/SKILL.md` (present state vs. `*(designed, not yet implemented)*`, no lifecycle labels as technical identifiers, valid relative Markdown links).
3. **Scope stays minimal and reversible:** Changes reuse or deepen existing seams instead of adding parallel abstractions. Decisions that are hard to reverse, surprising without context, and backed by real trade-offs are recorded as sparse ADRs under `docs/adr/`.
4. **Tests verify observable behavior:** New or changed behavior has targeted tests that fail when the invariant breaks. `ruff check MDWFutils tests` and `pytest -q` pass locally.
5. **Secrets and production data stay protected:** No credential files (`config/*.env`, `.env*`), tokens, or private cluster secrets are staged. Any command that mutates real ensembles or databases was explicitly confirmed.

## Sign-Off Trailer Format

Compute the 12-character checklist digest from the repository root:

```bash
python3 -c "import hashlib, pathlib; print(hashlib.sha256(pathlib.Path('docs/design-review.md').read_bytes()).hexdigest()[:12])"
```

Include a trailer line at the end of your commit message:

```text
Design-Signed-Off-By: <your-name> (<12-hex-digest>)
```

Merge commits (`Merge ...`) and autosquash commits (`fixup! ...`, `squash! ...`, `amend! ...`) are exempt from the trailer check.
If this checklist changes, its digest changes automatically, prompting contributors to re-read it before the next sign-off.
