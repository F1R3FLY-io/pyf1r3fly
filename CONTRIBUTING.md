# Contributing

Thank you for your contribution to a [F1R3FLY.io](https://github.com/F1R3FLY-io)
project. The organization policy is in
[F1R3FLY-io/.github](https://github.com/F1R3FLY-io/.github). If this file
does not agree with it, the organization policy applies.

## Before You Start

1. Read the [README](README.md).
2. Look at the open pull requests. The work can already be in progress.
3. Read [docs/ToDos.md](docs/ToDos.md) on `dev`. Look for a task that covers
   the work, and for a claim on that task.
4. Read [docs/coordination.md](docs/coordination.md) if the change affects
   system-integration or the node.
5. For a protocol or ecosystem proposal, write a
   [FIP](https://github.com/F1R3FLY-io/FIPS), not a pull request.

GitHub Issues are turned off for this repository. Describe a bug in the pull
request that fixes it, or tell a maintainer. Report a vulnerability as
[SECURITY.md](SECURITY.md) tells you.

## Planning and Task Tracking

Maintainers, contributors and AI agents use the same task files in `docs/`.

- A user story in [docs/UserStories.md](docs/UserStories.md) gives a need.
- An epic in [docs/ToDos.md](docs/ToDos.md) holds the tasks for that need.
- Each task has a `TASK-NNN-N` identifier and an `acceptance` list.
- Claim a task before you work on it. Set `status`, `claimed_by` and
  `claimed_at` in the task.
- Completed epics go to [docs/CompletedTasks.md](docs/CompletedTasks.md).
  Deferred work goes to [docs/Backlog.md](docs/Backlog.md).

## Branches and Commits

- Make your branch from `dev`, and open the pull request into `dev`.
- Use one of these branch prefixes: `feat/`, `fix/`, `docs/`, `ci/`,
  `refactor/`, `test/`, `chore/` or `hotfix/`.
- The promotion workflow makes the `promote/*` and `backmerge/*` branches. Do
  not make them yourself.
- Use [Conventional Commits](https://www.conventionalcommits.org/): `feat:`,
  `fix:`, `docs:`, `ci:`, `refactor:`, `test:`, `chore:`.
- Keep each pull request to one subject.
- When you continue the pull request of a different person, keep the commit
  history. Do not squash the commits of that person without consent.

### Hotfixes

Some work cannot wait for the next promotion from `dev` to `main`. Examples
are a defect in `main` that system-integration needs fixed, a broken CI
pipeline and a security fix. Make a `hotfix/<topic>` branch from `main`, and
open the pull request into `main`. After the merge, run a back-merge so that
`dev` gets the fix.

## Local Checks

Install the git hooks once:

```bash
./scripts/setup-hooks.sh
```

The pre-commit and pre-push hooks run these checks. You can also run them
yourself:

```bash
./scripts/check-changes.sh --all     # ruff, YAML, shellcheck, mypy and the unit tier
F1R3FLY_NODE_BINARY=/path/to/node venv/bin/python -m pytest -m integration f1r3fly/tests/integration
```

The integration tier needs a f1r3node-rust binary. If you cannot run a check,
write that in the pull request.

## Changes to the Node Interface

- **Protocol buffers:** do not edit `f1r3fly/pb/`. Run `./update-protobufs`
  with the node commit, then `./update-generated`. `protobuf/SOURCE` records
  the node commit. Use the `grpcio-tools` and `mypy-protobuf` versions that
  `pyproject.toml` pins.
- **Block hashes and commitments:** the tests in
  `f1r3fly/tests/test_block_hash.py` use blocks that a node made. Add a block
  from the node when you change the hash or the commitment.
- **Public API:** system-integration imports this library. Before you rename
  or remove a public name, search system-integration for it. Record the change
  in [CHANGELOG.md](CHANGELOG.md).

## Pull Requests

Use the pull request template. Each pull request tells **what** changed,
**why** it changed, and **how** you verified it. For a change that the
integration tier tests, name the node build.

A pull request is ready for review when these conditions are true:

- [ ] The CI checks pass, or the pull request explains an unrelated failure.
- [ ] New behavior has tests.
- [ ] [CHANGELOG.md](CHANGELOG.md) records changes to the public API.
- [ ] Code, commits, fixtures and logs contain no secrets, credentials or PII.

GitHub records this repository as a fork of `rchain/pyrchain`. The web UI and
`gh` therefore select `rchain/pyrchain` as the base repository. Use the link
that the pre-push hook prints, or change the base repository to
`F1R3FLY-io/pyf1r3fly` by hand. The [README](README.md#opening-a-pull-request)
gives the details.

The maintainers examine correctness, tests, scope and agreement with the node.
Answer review comments with new commits. Do not force-push over reviewed
commits.

## Merging

Mergify merges all pull requests into `dev` and `main`. Do not merge a pull
request by hand.

1. CI runs 8 checks on each pull request. A maintainer approves the pull
   request.
2. Tick the Mergify queue checkbox, or comment `@Mergifyio queue`. Mergify
   does not queue a pull request without this request.
3. Mergify updates the branch with the base, runs the checks again and merges
   with a merge commit.

A push after the queue request starts the checks again. If Mergify removes the
pull request from the queue, the pull request timeline gives the reason.

Only `promote/*` and `hotfix/*` branches can go into `main`. A maintainer runs
the **Promote and Back-merge** workflow to move `dev` into `main`, and to move
`main` back into `dev`. A different maintainer approves the promotion pull
request. The [README](README.md#ci-and-merging) gives the checks and the flow.

## Forks

Contributors without write access open pull requests from a fork. The pre-push
hook prints the correct link for a fork branch. The checks run on the fork
pull request, and the `dev` queue accepts it.

## Documentation

- Change the Markdown files when commands, paths, workflows or the public API
  change.
- Make examples that operate from the repository root, or tell where they
  operate from.
- Use relative links to files in this repository. For a file in a different
  repository, use its GitHub URL.
- The Markdown Link Check CI job examines all links.

## AI-Assisted Contributions

You can use AI tools. [AGENTS.md](AGENTS.md) and [CLAUDE.md](CLAUDE.md) give
the instructions for agents. You are responsible for each line that you
submit. Examine generated output as you would examine the work of a colleague.
For a commit from an autonomous agent session, start the subject with
`[agent]`. Do not add assistant attribution or `Co-Authored-By` lines.

## Security and Privacy

- Do not commit API keys, tokens, credentials, private keys or `.env` files.
- Remove PII from code, comments, tests, fixtures and logs. Use reserved
  examples such as `user@example.com` and `192.0.2.1`.
- Report a vulnerability privately. See [SECURITY.md](SECURITY.md).
- If you commit a secret by accident, do not push. If you pushed it already,
  tell a maintainer immediately.

## License

This repository uses the GNU General Public License, version 3. See
[LICENSE](LICENSE). When you open a pull request, you agree that your
contribution is distributed under that license.
