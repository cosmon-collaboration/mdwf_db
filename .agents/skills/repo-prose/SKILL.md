---
name: repo-prose
description: Repository technical prose standard. Use when drafting or editing Markdown docs, architecture specs, ADRs, glossaries, READMEs, or docstrings in this repository.
---

# Repository Technical Prose Standard

Apply these rules whenever creating or editing documentation, architecture specs, ADRs, glossaries, or module docstrings in this repository.

## 1. Separate Present State from Target Design

- Describe currently implemented behavior in **present tense**, grounded in actual repository modules and commands.
- Mark planned or unimplemented behavior explicitly with `*(designed, not yet implemented)*` at the section heading or inline at the first mention in a paragraph.
- Keep implemented baseline sections distinct from target-architecture sections so readers never mistake a design intent for live production code.

## 2. Never Use Lifecycle Labels as Technical Identifiers

- Name files, modules, classes, CLI commands, schema keys, and docs after their domain role (for example, `StorageRepository`, `Artifact`, `docs/format-spec.md`, `docs/operating.md`).
- Never embed lifecycle or sequence labels such as `v2`, `new_`, `legacy_`, `redesign_`, `phase3_`, or `p0_` in technical identifiers or document names.
- Reserve `v1` strictly for concrete migration or compatibility notes referring to the deployed MongoDB schema.

## 3. Match Canonical Vocabulary

- Use the exact terms defined in `GLOSSARY.md` (`Dataset`/`Ensemble`, `Sample Key`/`Configuration`, `Location`, `Run Directory`, `Artifact`, `Build`, `Operation`, `Spool Event`, `Archive Record`, `Domain Scheme`, `Workflow Pack`).
- Use one consistent term per concept; avoid rotating synonyms in specs.
- Keep `GLOSSARY.md` free of implementation details, migration plans, or framework choices.

## 4. Keep a Single Source of Truth

- Link to authoritative specs, schemas, or CLI `--help` instead of duplicating command tables or parameter lists across multiple documents.
- Use repository-relative Markdown links (`[format spec](format-spec.md)`, `[glossary](../GLOSSARY.md)`). Broken relative links fail `tests/test_architecture_boundaries.py`.

## 5. Write Direct, Scannable Technical Prose

- Lead each section with the concrete status, rule, or decision before giving background.
- Prefer active voice, short sentences, and concise tables or bullet lists over long walls of prose.
- Verify every file path, environment variable, and command example against the live codebase before saving.
