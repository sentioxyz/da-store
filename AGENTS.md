# AGENTS.md

Guidance for coding agents working in this repository — the Sentio Network DA payload store (`da-store`). `README.md` covers build and test, `docs/architecture.md` the design and trust model, and `docs/operations.md` the operator reference.

## Design docs

Specs, implementation plans, rollout plans, roadmaps and reports for this repo are kept outside it, in the maintainers' internal design docs.

- Do not add `docs/superpowers/`, `docs/specs/` or `docs/plans/` here.
- Cite a design by name and date, for example `internal design doc "DA read cache" (2026-11-09)`, never by a path or URL into a private repository.
- Do not reference private repositories, their issue numbers, or deployment identifiers (account ids, bucket names, hostnames) in code, comments, tests, docs, commit messages or pull requests.
- What stays here: `README.md` and the user-facing docs, `docs/architecture.md` and `docs/operations.md`. Keep them in step with the code: a new flag or metric goes into `docs/operations.md` in the same change.
