---
doc_type: backlog
version: "1.0"
last_updated: "2026-12-01"
---

# Backlog

This document captures deferred work, future ideas, and low-priority items that aren't ready for active development.

**Document Structure**
- Active work: `docs/ToDos.md`
- User stories: `docs/UserStories.md`
- Completed work: `docs/CompletedTasks.md`
- Deferred work: This file (`docs/Backlog.md`)

**Task structure standard:** `docs/common/epic-task-structure.md` in the
workspace profile repository. See "Workspace references" at the end of this file.

---

## Backlog Categories

Items are organized by category and rough priority within each category.

---

### Technical Debt

Items that improve code quality, performance, or maintainability but aren't blocking active development.

---

#### BACKLOG-TD-001: Detach the repository from the rchain/pyrchain fork network

```yaml
---
backlog_id: BACKLOG-TD-001
title: "Detach the repository from the rchain/pyrchain fork network"
category: technical_debt
priority: p3
added_at: 2026-12-01
reason_deferred: "Only GitHub Support can detach a fork. The docs and the gh default repository work around it."
promotion_criteria:
  - "Another pull request goes to rchain/pyrchain or to the legacy master branch by mistake"
---
```

**Description:** Ask GitHub Support to detach `F1R3FLY-io/pyf1r3fly` from the
`rchain/pyrchain` fork network.

**Benefit:** The web UI and the link that `git push` prints then offer
`F1R3FLY-io/pyf1r3fly` as the base repository.

---

### Feature Ideas

Future features that have been identified but aren't yet prioritized.

---

#### BACKLOG-FI-001: Print the correct compare link after a push

```yaml
---
backlog_id: BACKLOG-FI-001
title: "Print the correct compare link after a push"
category: feature_idea
priority: p3
added_at: 2026-12-01
user_story: null
reason_deferred: "BACKLOG-TD-001 removes the need for it"
promotion_criteria:
  - "The fork cannot be detached"
---
```

**Description:** After its checks pass, the pre-push hook prints
`https://github.com/F1R3FLY-io/pyf1r3fly/compare/dev...<branch>`, or `main`
for `promote/*` and `hotfix/*` branches.

**Value Proposition:** Contributors get a link with the correct base
repository and branch.

---

### Research & Exploration

Items that need investigation before they can become actionable tasks.

---

#### BACKLOG-RE-001: Run the integration tier on a protocol 7 node

```yaml
---
backlog_id: BACKLOG-RE-001
title: "Run the integration tier on a protocol 7 node"
category: research
priority: p2
added_at: 2026-12-01
questions:
  - "Which node image runs protocol 7 after f1r3node-rust PR #1118 merges?"
  - "Must the integration tier run both protocols?"
---
```

**Context:** `.github/node-image.env` pins a protocol 1 node. Only the unit
tests cover the v6 block hash.

**Expected Outcomes:** A decision on the node image, or images, for the
integration job.

---

### Dependencies & Blockers

Items waiting on external factors (upstream releases, third-party APIs, etc.)

---

#### BACKLOG-DB-001: Remove python-ecdsa from system-integration

```yaml
---
backlog_id: BACKLOG-DB-001
title: "Remove python-ecdsa from system-integration"
category: dependency
priority: p3
added_at: 2026-12-01
blocked_by_external: "A system-integration pull request"
expected_resolution: "With the repin in TASK-004-2"
---
```

**Description:** system-integration lists `ecdsa` in its `pyproject.toml` but
does not import it.

**When Unblocked:** Confirm that the system-integration repin removed it.

---

## Backlog Template

Use this template when adding new backlog items:

```yaml
---
backlog_id: BACKLOG-XX-XXX
title: "Short descriptive title"
category: technical_debt | feature_idea | research | blocked_external
priority: p3
added_at: YYYY-MM-DD
reason_deferred: "Why this isn't active yet"
promotion_criteria:
  - "Condition that would make this active"
---
```

---

## Promoting Items to Active Work

When a backlog item is ready for active development:

1. Create an epic in `docs/ToDos.md` based on the backlog item
2. Create or link a user story in `docs/UserStories.md` if needed
3. Remove the item from this backlog (or mark as `promoted: true`)
4. Add a note referencing the original backlog ID

---

## References

- **Active Work:** `docs/ToDos.md`
- **User Stories:** `docs/UserStories.md`
- **Completed Work:** `docs/CompletedTasks.md`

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
