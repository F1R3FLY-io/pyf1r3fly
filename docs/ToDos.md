---
doc_type: todos
version: "1.0"
last_updated: "2026-12-01"
mr_status:
  ready: false
  target_branch: dev
---

# Tasks and Epics

This document tracks implementation work through **epics** (logical groupings of related tasks).

**Document Structure**
- Active work: This file (`docs/ToDos.md`)
- User stories: `docs/UserStories.md`
- Completed work: `docs/CompletedTasks.md`
- Backlog: `docs/Backlog.md`

**Task structure standard:** `docs/common/epic-task-structure.md` in the
workspace profile repository. See "Workspace references" at the end of this file.

---

## MR/PR Tracking

When all tasks in this file are complete and ready for merge, update the frontmatter:

```yaml
mr_status:
  ready: true
  target_branch: dev
  title: "feat: <pull request title>"
  description: |
    ## Summary
    - [Completed items]

    ## Test plan
    - [x] All tests passing
  labels: ["feature", "enhancement"]
```

---

## Active Epics

<!-- Epics are ordered by priority. Work on the highest priority epic first. -->

---

### EPIC-004: Follow f1r3node-rust PR #1118 and repin system-integration

```yaml
---
epic_id: EPIC-004
title: "Follow f1r3node-rust PR #1118 and repin system-integration"
status: blocked
priority: p1
user_story: null
blocked_by: []
created_at: 2026-12-01
claimed_by: null
claimed_at: null
tasks:
  - id: TASK-004-1
    title: "Point protobuf/SOURCE at the PR #1118 merge commit"
    status: blocked
    acceptance:
      - "protobuf/SOURCE names the merge commit of PR #1118 on ca-canary"
      - "If the merged protos differ from b13ed0f55, f1r3fly/pb is regenerated with the pinned generators"
  - id: TASK-004-2
    title: "Ask for a system-integration repin to a pyf1r3fly main commit that has #17, #18 and #21"
    status: pending
    acceptance:
      - "The request names the pyf1r3fly commit"
      - "The request asks system-integration to remove its unused ecdsa dependency"
---
```

**Context:** pyf1r3fly's protos come from the head of PR #1118 (`b13ed0f55`),
not from a merged commit. system-integration still pins pyf1r3fly `4461d72`.
`docs/coordination.md` gives the pins.

**Scope:**
- In: `protobuf/SOURCE`, a regeneration if necessary, and the repin request.
- Out: changes to system-integration or f1r3node-rust from a pyf1r3fly session.

---

### EPIC-005: Repository hygiene after the first promotion

```yaml
---
epic_id: EPIC-005
title: "Repository hygiene after the first promotion"
status: in_progress
priority: p2
user_story: null
blocked_by: []
created_at: 2026-12-01
claimed_by: null
claimed_at: null
tasks:
  - id: TASK-005-1
    title: "Merge the back-merge pull request #23 (main into dev)"
    status: complete
    acceptance:
      - "main is not ahead of dev"
  - id: TASK-005-2
    title: "Confirm that Dependabot alert #1 is closed"
    status: complete
    acceptance:
      - "The alert state is fixed or closed"
  - id: TASK-005-3
    title: "Decide what to do with the legacy master branch"
    status: pending
    acceptance:
      - "The branch is deleted, or a ruleset protects it and the docs give its purpose"
  - id: TASK-005-4
    title: "Close or retarget the old pull requests #7 and #12 into main"
    status: pending
    acceptance:
      - "Each is closed, or its base is dev"
  - id: TASK-005-5
    title: "Decide the version scheme and fill docs/roadmap.md"
    status: pending
    acceptance:
      - "pyproject.toml and the tags use the same version scheme"
      - "docs/roadmap.md has no template markers"
  - id: TASK-005-6
    title: "Add CONTRIBUTING.md, SECURITY.md and CHANGELOG.md, and make the README agree with f1r3node-rust"
    status: review
    acceptance:
      - "The README install section does not name PyPI"
      - "The STE Check passes on README.md, CONTRIBUTING.md, SECURITY.md and CHANGELOG.md"
      - "Markdown Link Check passes"
  - id: TASK-005-7
    title: "Decide whether to turn on GitHub Issues"
    status: pending
    acceptance:
      - "Issues are on, or CONTRIBUTING.md still says where to report a bug"
  - id: TASK-005-8
    title: "Confirm the license (GPL-3.0 now; f1r3node-rust uses Apache 2.0)"
    status: pending
    acceptance:
      - "LICENSE, pyproject.toml and the README name the same license"
---
```

**Context:** The merge flow works. These items close the setup.

---

<!-- Add more epics following the same format -->

---

## Epic Template

Use this template when adding new epics:

```yaml
---
epic_id: EPIC-XXX
title: "Short descriptive title"
status: pending
priority: p2
user_story: US-XXX
blocked_by: []
created_at: YYYY-MM-DD
claimed_by: null         # Implementer ID: human-{email}, {tool}-session[-{id}], or {team}/{role}
claimed_at: null
tasks:
  - id: TASK-XXX-1
    title: "Task description"
    status: pending
    acceptance:
      - "Measurable acceptance criterion"
---
```

---

## Task States

| Status | Meaning | Next Action |
|--------|---------|-------------|
| `pending` | Not started | Available to claim |
| `in_progress` | Being worked on | Continue or handoff |
| `blocked` | Waiting on dependency | Check `blocked_by` |
| `complete` | Done | Move to CompletedTasks.md |

The parser accepts only these four values. For a task that waits for review, keep `status: in_progress` and set `review_requested_at` and `review_type`. Move deferred work to `docs/Backlog.md`. Do not use `status: deferred`.

---

## Workflow

1. **Find next task**: Use `/nextTask` to identify the highest priority unclaimed task
2. **Claim task**: Set `claimed_by` in the Implementer Identification format (`docs/common/stigmergic-collaboration.md` in the workspace profile; see "Workspace references") and set `status: in_progress`
3. **Implement**: Use `/implement` to execute with full context
4. **Complete**: Mark `status: complete` when acceptance criteria met
5. **Move epic**: When all tasks complete, move epic to `docs/CompletedTasks.md`

---

## References

- **User Stories:** `docs/UserStories.md`
- **Completed Work:** `docs/CompletedTasks.md`
- **Backlog:** `docs/Backlog.md`
- **MR/PR Tracking Standard:** `docs/common/todos-mr_pr-tracking-standard.md` in the workspace profile (see "Workspace references")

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

```yaml cross-reference
reference:
  purpose: current
  repository: https://gitlab.com/smart-assets.io/gitlab-profile
  checkout: ../../../SA/top-level-gitlab-profile
  revision: master
  path: docs/common/stigmergic-collaboration.md
  url: https://gitlab.com/smart-assets.io/gitlab-profile/-/blob/master/docs/common/stigmergic-collaboration.md
```

```yaml cross-reference
reference:
  purpose: current
  repository: https://gitlab.com/smart-assets.io/gitlab-profile
  checkout: ../../../SA/top-level-gitlab-profile
  revision: master
  path: docs/common/todos-mr_pr-tracking-standard.md
  url: https://gitlab.com/smart-assets.io/gitlab-profile/-/blob/master/docs/common/todos-mr_pr-tracking-standard.md
```
