# Contributing to Cello

Bugs and feature requests: open an issue. Security problems: follow the Security policy, never a public issue.

1. Fork, branch from `main`, one concern per PR.
2. `make bootstrap`, then `make doctor`.
3. Follow `AGENTS.md` and `docs/ENGINEERING.md`; architecture changes and new Go dependencies need an ADR in `docs/adr/`.
4. Run `make check` before pushing.
5. Fill in the PR template.

Contributions are licensed under the Apache License 2.0 (`LICENSE`).
