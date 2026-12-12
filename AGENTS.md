# Project instructions

## Commits

- Before ending every implementation response, commit all completed, task-owned file changes.
- Group changes into coherent commits containing two or three changed files each. Plan file groups accordingly; do not add unrelated changes merely to meet the batch size.
- Run the checks appropriate to each change before committing. Review the staged diff and commit contents.
- Never include secrets, generated databases, build output, or unrelated user changes. Never discard user work.
- Report commit IDs, validation results, and any changes that could not be committed. Do not claim a commit succeeded without checking Git.

## Architecture and correctness

- Follow `docs/system-design.md`; record material deviations explicitly.
- Keep the database self-hostable without mandatory managed services.
- All database writes must use the mutation coordinator. Events, receipts, rollups, commit IDs, and journal changes must commit atomically.
- Treat analytical semantics, tenant scope, duplicate delivery, late events, and subscription handoff as correctness requirements.
- Treat throughput and latency targets as unverified until measured. Label prototype limitations clearly.
- Do not expose arbitrary SQL or claim that executing trusted local code is a sandbox.
