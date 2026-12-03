# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

- Updated the offline CI workflow to bind `RUFF_CACHE_DIR` and `MEDIA_BASE_DIR` at step scope via `runner.temp`, added Ruff lint/format checks with pinned development dependencies, and set explicit job timeout and read-only permissions.
- Reorganized documentation around `README.md`, `docs/architecture.md`, `docs/contracts.md`, and `docs/verification.md`, upgrading diagrams to Mermaid architecture, state-transition, and upload-protection sequence flows.
- Added regression coverage for publish-confirm-before-ACK ordering on retry and dead-letter paths, upload CAS preemption failures, and post-commit cleanup failure isolation (preserving committed `uploaded` status without triggering duplicate uploads).
- Completed `.env.example` with all 39 environment variables read by workers, scripts, and `entrypoint.sh`, and added the repository MIT `LICENSE`.
