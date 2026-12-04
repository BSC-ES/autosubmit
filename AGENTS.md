# AGENTS.md

Instructions for AI coding agents working on Autosubmit. Read this before
editing code, tests, or docs. `CONTRIBUTING.md` is the guide for humans and
`.github/workflows/` is the source of truth for CI checks. Link to those files
instead of copying their commands. If a command, path, extra, or workflow
referenced here changes, update this file in the same change. If this file and
the repository configuration disagree, trust the configuration and tell the
human about the mismatch.

Autosubmit is a Python workflow manager from the Barcelona Supercomputing
Center. It creates experiment folders, generates job scripts, submits them to
HPC schedulers, tracks job status, and stores metadata in a database. It runs
production experiments, so correctness and backward compatibility matter more
than speed of change.

## Repository map

| Path | Contents |
| --- | --- |
| `autosubmit/` | Package source. `job/`, `platforms/`, `workflow/`, `database/`, `experiment/`, `monitor/` hold the core. |
| `autosubmit/scripts/` | CLI entry points, one per `autosubmit` subcommand. |
| `test/unit/` | Unit tests. `pytest.ini` also collects `autosubmit/` for doctests. |
| `test/integration/` | Integration tests, some need Docker, Slurm, Postgres, or SSH. |
| `test/regression/` | Regression tests, run without marker filters in CI. |
| `docs/source/` | Sphinx documentation in reStructuredText. |
| `scripts/` | Repository maintenance scripts, not the CLI. |
| `VERSION` | Single source of the Autosubmit version. |

## Sources of truth

- `CONTRIBUTING.md` for setup, tests, and the human workflow.
- `.github/workflows/lint.yml` for the required ruff and mypy commands.
- `.github/workflows/ci.yaml` for the test matrix and the docs build.
- `.github/PULL_REQUEST_TEMPLATE.md` for the PR checklist.
- `pyproject.toml` and `pytest.ini` on the target branch for Python version,
  dependencies, extras, ruff version, and pytest markers.
- `docs/source/devguide/` for internal architecture.

## Workflow

1. Run `git status` before editing. Note existing modified and untracked files;
   they are the human's work, not yours.
2. Read the code you will change, its callers, and its tests before editing.
3. Look for an existing helper or pattern before adding a new function, class,
   or abstraction.
4. Make the smallest change that solves the task. One concern per change.
5. For a bug fix, add a regression test (see [Hard rules](#hard-rules)).
6. Run the relevant checks below, then read the complete `git diff` and remove
   anything you did not intend to change.
7. Report as described in [Completion report](#completion-report).

## Setup and commands

Create `.venv` and run `pip install -e ".[all]"`, as the CI test and docs jobs
do (the lint and mypy jobs install only `.[lint]` and `.[mypy]`). The only
extras are `tests`, `lint`, `mypy`, `docs`, `postgres`, `benchmark`, and `all`. The
`docs` extra installs Sphinx only on Python 3.11 or later. Use the venv
binaries `.venv/bin/python -m pytest`, `.venv/bin/ruff`, and `.venv/bin/mypy`.

Passing `-m` replaces the default marker filter in `pytest.ini`, it does not
add to it. Whenever you pass `-m`, write the full filter out; never use
`-m ""` or a shell variable that may be empty:

```bash
.venv/bin/python -m pytest test/unit -m "not docker and not postgres and not slurm and not local and not profile and not profilelong and not benchmark"
.venv/bin/python -m pytest test/integration -m "not docker and not postgres and not slurm and not local and not profile and not profilelong and not benchmark"
```

These filters deliberately leave out environment-dependent tests. They are a
safe local subset, not the full suite: CI also runs the `docker`, `postgres`,
and `slurm` tests and the regression suite. Say so when you report results.
To run one file or test, replace the directory with `<path>::<test>` and keep
the same `-m` filter. Some tests read `$USER`; in a container without it,
collection fails with `KeyError: 'USER'` (an environment failure).

| Task | Command |
| --- | --- |
| Lint changed Python | `.venv/bin/ruff check <files>` |
| Required types | The six-package mypy job from `.github/workflows/lint.yml` |
| Tests | The two commands above |
| Docs | `cd docs && make xml_coverage` when docstrings, CLI help, or examples change |
| Dead code | `vulture autosubmit`, only if installed. Findings are candidates: entry points and plugins are loaded dynamically |

Do not override `pytest.ini` `addopts`. Do not widen `[tool.ruff.lint] ignore`.

### Known mismatches

Report these if they affect you; do not fix them as a side effect of a task.

- The default `-m` in `pytest.ini` names `asprofile`, which is not a registered
  marker. With `--strict-markers`, pytest 9.2 (allowed by `pyproject.toml`)
  stops with `Unknown marker(s) in '-m' expression` before running any test.
  The default also does not exclude `profilelong`, although `CONTRIBUTING.md`
  says it does. So do not run plain `pytest`; use the explicit filters above,
  and never put `asprofile` in a filter.
- Vulture is configured in `[tool.vulture]` but is not in any extra. Do not
  install it or add a dependency group for it unless the human asks.

## Tests and Docker

- Tests marked `docker`, `slurm`, `postgres`, and `local` need services or a
  developer machine. Run them only when your change touches that area, with an
  explicit marker such as `-m slurm`, and say so in your report.
- Tests that use Testcontainers start their own containers. Do not start
  containers manually for those tests.
- If Docker or another service is unavailable, report an environment failure.
  Do not skip the tests silently and do not report them as passed.
- Never commit runtime data under `docker/postgres/` (`database/`,
  `experiments/`, `logs/`, `metadata/`).

## Python and docstrings

- Add PEP484 type hints in the signature. Do not repeat types in the docstring
  or add `:type:`/`:rtype:` tags.
- Use Sphinx fields `:param name:`, `:return:`, and `:raise Type:`. Omit
  `:return:` when the function returns `None`.
- The first line of a docstring is a short title, then a blank line and the
  rest of the documentation.
- Docstrings are reStructuredText parsed by Sphinx. Use double backticks for
  literals such as ``experiment``. End an introductory line with `::` and
  indent code examples with spaces.
- Prefer `...` over `pass` for an intentionally empty body. Both are excluded
  from coverage by `.coveragerc`, but `...` reads as deliberate.
- A small, pure, self-contained function can use a doctest instead of a unit
  test. Do not write doctests that need docker, slurm, postgres, or network.
- Use `pathlib.Path` for filesystem paths and SQLAlchemy idioms for database
  code, not raw SQLite.

## Autosubmit safeguards

- Keep backward compatibility for CLI options, configuration keys, YAML and
  `autosubmitrc` settings, database contents, and existing experiments unless
  the human asks otherwise. Old experiments must still load.
- Follow the architecture and patterns already used in the module you edit.
- Ask before adding or upgrading a dependency, or changing a database schema
  or migration.
- When you touch `job/`, `platforms/`, `workflow/`, `database/`, or
  `autosubmit/git/`, consider scheduler differences, remote execution over SSH,
  retries and timeouts, concurrent runs and locks, partial failures, and
  whether job and workflow state stay consistent after an error. Say in your
  report which of these you checked.

## TODO and FIXME comments

- A `TODO`, `FIXME`, or `XXX` comment is context, not a task. Do not implement,
  rewrite, or remove one unless the human asks for that specific item.
- If your change makes one obsolete or affects it, say so in your report and
  let the human decide.
- Do not add a new one without an issue reference, for example
  `# TODO: handle retries (#1234)`.

## Before opening a pull request

Follow `.github/PULL_REQUEST_TEMPLATE.md`. A PR that ignores it can be closed.

1. Run `ruff check` on every changed Python file, including new untracked ones,
   then the required mypy job on its six packages. Fix what it reports.
2. Run the tests that cover the modules you touched, plus the doctests when you
   edited `autosubmit/`.
3. Update `CHANGELOG.md` and `docs/source/` only for user-facing changes or when
   behavior, configuration, or CLI help changes. Follow the existing CHANGELOG
   section and bullet style.
4. Update `pyproject.toml` when a dependency changes (after approval), keeping
   the correct extra group and `all` consistent.

## Git and filesystem safety

- Never commit, push, tag, rebase, force-push, or open a pull request unless
  the human explicitly asks. Leave changes in the working tree.
- Never discard uncommitted work. Do not run `git reset --hard`, `git clean`,
  `git checkout -- <path>`, `git restore` on files you did not change,
  `git stash drop`, or `rm -rf` on tracked or untracked files without explicit
  approval.
- Preserve untracked files and existing changes. If one is in your way, stop
  and ask.
- Do not edit or commit generated, ignored artifacts such as `docs/build/`,
  `*.egg-info/`, `.coverage*`, `coverage.xml`, `htmlcov/`, and `dist/`. A
  tracked file can match an ignore pattern (for example `.benchmarks/*.py`),
  so check `git ls-files <path>` before refusing to edit one.

## Hard rules

- Never run remote commands (`ssh`, `scp`, `sftp`, remote `rsync`), `gh`
  mutations, package publishing, `docker push`, or non-GET `curl`/`wget`.
- Never turn off a check to hide a failure. No blanket `# type: ignore`, no
  `# noqa`, no unjustified skip, no weakened assertion, no edits to
  `pytest.ini` or the ruff ignore list. A conditional skip with a stated reason
  (for example a missing tool or an unsupported platform) is fine. Otherwise
  fix the code or ask.
- Never reformat, rename, or move code outside the changed lines. If a
  formatter touches unrelated lines, revert only those lines.
- Every bug fix needs a regression test that passes after the fix and, where
  practical, fails before it. If that is not feasible, explain why in your
  report. Before writing custom test logic, check the markers in `pytest.ini`, then
  `skipif`, `xfail`, `parametrize`, and `usefixtures`.

## Security

- Never read or print `.env`, keys, credentials, or files under `.ssh`.
- Never put secrets in code, tests, logs, or commit messages.
- Do not run `autosubmit` against a real `~/.autosubmitrc`, real experiments,
  or real HPC platforms. Use the test fixtures, which never need a real host.

## Completion report

End every task with:

- **AI disclosure:** a plain statement that the changes were made by an AI
  agent, naming the tool and model if known. When you draft a commit message
  or PR description, include the same statement there; the human who submits
  the PR stays responsible for reviewing it.
- **Changes:** what you changed and the files affected.
- **Checks run:** each exact command and its actual result (passed, failed,
  errored). A test passed only if it ran to completion and passed.
- **Not run:** checks or test groups you skipped, and why.
- **Failures:** mark each as a code failure or an environment failure (missing
  Docker, network, service, or tool).
- **Risks:** known limitations, compatibility concerns, and anything the
  reviewer should look at closely.

