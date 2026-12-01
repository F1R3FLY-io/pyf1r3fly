---
doc_type: completed_tasks
version: "1.0"
last_updated: "2026-12-01"
---

# Completed Tasks

This document archives completed epics and tasks for historical reference and progress tracking.

**Document Structure**
- Active work: `docs/ToDos.md`
- User stories: `docs/UserStories.md`
- Completed work: This file (`docs/CompletedTasks.md`)
- Deferred work: `docs/Backlog.md`

**Task structure standard:** `docs/common/epic-task-structure.md` in the
workspace profile repository. See "Workspace references" at the end of this file.

---

## Completed Epics

<!-- Epics are listed in reverse chronological order (newest first) -->

---

### EPIC-003: Repository standards, CI and the merge flow

```yaml
---
epic_id: EPIC-003
title: "Repository standards, CI and the merge flow"
status: complete
priority: p1
user_story: null
completed_at: 2026-12-01
completed_by: claude-session-7f651cfa
mr_pr: "#18, #19, #22"
tasks:
  - id: TASK-003-1
    title: "Split the tests into a unit tier and an integration tier that starts a standalone node"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-003-2
    title: "CI jobs: Promotion Source, lint, unit tests on Python 3.10 to 3.13, integration tests, link check"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-003-3
    title: "ruff for lint and format, in place of isort; keep mypy"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-003-4
    title: "pre-commit and pre-push hooks that run scripts/check-changes.sh"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-003-5
    title: "Agent docs, docs/coordination.md and the pull request template"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-003-6
    title: "Promote and Back-merge workflow and the Mergify merge queue"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-003-7
    title: "Repository setup: promotion App, release-credentials environment, rulesets"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-003-8
    title: "First promotion of dev into main"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-003-9
    title: "The pre-push hook prints the correct pull request link"
    status: complete
    completed_at: 2026-12-01
---
```

**Summary:** pyf1r3fly has the same CI, hooks, merge queue and promotion flow
as system-integration and f1r3node-rust. Changes go to `dev` through Mergify.
The Promote and Back-merge workflow moves them to `main`.

**Key Changes:**
- #18: the integration tier, the CI jobs, ruff, the hooks, the agent docs, the
  promotion workflows and `.mergify.yml`.
- #19: `.mergify.yml` on `main`, where Mergify reads it.
- #22: the first promotion of `dev` into `main`.
- Rulesets `dev-nodelete`, `devProtect` and `main-nopush`.

**Lessons Learned:**
- GitHub runs a `workflow_dispatch` workflow only from the default branch. The
  first promotion therefore was a pull request that a person opened.
- Mergify reads its configuration from the default branch only.
- The web UI offers the `rchain/pyrchain` fork parent as the base. After a
  change to the base repository, the base branch can stay `master`. Pull
  request #20 merged into the legacy `master` branch in this way.
- Git exports `GIT_*` variables to hooks. Tests that run git in a hook must
  remove them.

---

### EPIC-001: Node block commitments for system-integration PR #210

```yaml
---
epic_id: EPIC-001
title: "Node block commitments for system-integration PR #210"
status: complete
priority: p1
user_story: null
completed_at: 2026-12-01
completed_by: claude-session-7f651cfa
mr_pr: "#17"
tasks:
  - id: TASK-001-1
    title: "Protos from f1r3node-rust PR #1118, with pinned generators"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-001-2
    title: "block_commitment and commitment_hash for slash evidence"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-001-3
    title: "Merkle block hash (scheme v3), with the v6 body for protocol 7 blocks"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-001-4
    title: "casper_protocol_version for the client and for a Status message"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-001-5
    title: "Fixtures from blocks that nodes produced"
    status: complete
    completed_at: 2026-12-01
---
```

**Summary:** The client computes block hashes and block commitments as the
node does, on node `dev` (protocol 1) and on `ca-canary` with PR #1118
(protocol 7).

**Key Changes:**
- `f1r3fly/crypto.py`: `block_commitment`, `commitment_hash` and the Merkle
  `gen_block_hash_from_block`.
- `F1r3flyClient.casper_protocol_version()`.
- File upload and download are removed, because the node protos do not define
  them.

**Lessons Learned:**
- The pinned `grpcio-tools` and `mypy-protobuf` reproduce `f1r3fly/pb` byte
  for byte. Use them for every regeneration.
- Check block hashes against blocks that a node produced, not only against
  golden values.

---

### EPIC-002: Replace python-ecdsa

```yaml
---
epic_id: EPIC-002
title: "Replace python-ecdsa"
status: complete
priority: p1
user_story: null
completed_at: 2026-12-01
completed_by: claude-session-7f651cfa
mr_pr: "#21"
tasks:
  - id: TASK-002-1
    title: "Sign and verify secp256k1 with the cryptography package"
    status: complete
    completed_at: 2026-12-01
  - id: TASK-002-2
    title: "Keep python-ecdsa signatures valid, in both directions"
    status: complete
    completed_at: 2026-12-01
---
```

**Summary:** Keys and signatures use `cryptography` (OpenSSL). python-ecdsa
is open to timing side channels (Dependabot alert #1) and is no longer a
dependency.

**Key Changes:**
- `f1r3fly.crypto.BadSignatureError` replaces `ecdsa.keys.BadSignatureError`.
- `sign_deterministic` stays deterministic, but its bytes differ from the
  python-ecdsa output.

**Lessons Learned:**
- A Dependabot alert closes only after the dependency graph of the default
  branch updates.

---

<!-- Add more completed epics following the same format -->

---

## Completion Statistics

<!-- Optional: Track metrics over time -->

| Period | Epics Completed | Tasks Completed | Notes |
|--------|------------------|-----------------|-------|
| 2026-11-30 to 2026-12-01 | 3 | 16 | Pull requests #17, #18, #19, #21 and #22 |

---

## Archive Format

When moving epics from `docs/ToDos.md` to this file:

1. Copy the entire epic block (YAML frontmatter + context)
2. Update `status: complete`
3. Add `completed_at`, `completed_by`, and optionally `mr_pr`
4. Update all task statuses to `complete` with `completed_at` dates
5. Add a brief **Summary** section
6. Optionally add **Key Changes** and **Lessons Learned**

---

## References

- **Active Work:** `docs/ToDos.md`
- **User Stories:** `docs/UserStories.md`
- **Backlog:** `docs/Backlog.md`

---

## Workspace references

```yaml cross-reference
reference:
  purpose: current
  repository: https://gitlab.com/smart-assets.io/gitlab-profile
  checkout: ../../../SA/top-level-gitlab-profile
  revision: master
  path: docs/common/epic-task-structure.md
  url: https://gitlab.com/smart-assets.io/gitlab-profile/-/blob/master/docs/common/epic-task-structure.md
```
