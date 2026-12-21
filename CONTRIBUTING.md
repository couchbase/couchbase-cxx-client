# Contributing

Read the [Couchbase Code of Conduct](CODE_OF_CONDUCT.md) before contributing.

## Discussion

- [Couchbase Forum](https://forums.couchbase.com)
- `#c-and-cplusplus` on [Discord](https://discord.com/invite/sQ5qbPZuTh)

## Reporting Issues

Report bugs and feature requests through
[GitHub Issues](https://github.com/couchbase/couchbase-cxx-client/issues).
The Couchbase Jira tracker (`CXXCBC`) is for maintainers only.

## Pull Requests

### Contributor License Agreement

Contributors must sign the Couchbase Contributor License Agreement (CLA) before
a pull request can be merged. Opening a pull request triggers a CLAassistant
comment with a link to sign or recheck the agreement.

### Commit History

Pull requests are integrated with **rebase and merge**. Keep commit history
free of fixup or trial commits:

- **Single commit by default.** Squash intermediate iterations, CI fixes, and
  review follow-ups into one commit for a single logical change.
- **Logical separation only.** Split into multiple commits only when each
  commit is a self-contained layer that builds on its own, for example:
  - a prerequisite refactor, followed by its caller or feature;
  - core implementation, followed by the public API;
  - implementation, followed by tests or documentation.
- **No intra-PR self-churn.** Later commits in a pull request must not rewrite
  or remove code added by earlier commits in the same pull request. Each commit
  should contribute to the net `base..head` diff.

### Commit Messages

Use an imperative subject and a three-section body wrapped at 72 columns
(prefix with `CXXCBC-NNNN:` when a Jira ticket exists):

```text
CXXCBC-1234: lowercase imperative summary (<= 72 chars, no trailing period)

Motivation
----------
What is wrong, missing, or blocked, and how it manifests.

Modifications
-------------
What the code now guarantees, and any non-obvious rationale.

Results
-------
What is true now, and anything still needing validation.
```

Rules:

- Use lowercase after `CXXCBC-NNNN:` (or a prefix such as `GHA:`, `cmake:`,
  `docs:`, `tests:` when no Jira ticket applies). Omit `(#N)`; GitHub appends
  it on merge.
- Hard-wrap body lines at 72 columns (URLs and trailers excepted).
- Describe the end state, not review rounds (no `fixup!`, `WIP`, "address
  review", or "fix CI" commits).
- Omit test pass/fail counts; name the regression or property verified.

### Pull Request Description

- Start with the issue link (`Fixes #<number>`, or
  `Fixes [CXXCBC-NNNN](https://jira.issues.couchbase.com/browse/CXXCBC-NNNN).`
  when a Jira ticket exists).
- Separate the problem, the change, and how it was verified.
- Omit test pass/fail counts.
- Update the description if rebases or review edits change the diff.

### Local Checks

See [README.md](README.md) for build commands and [test/README.md](test/README.md)
for running and writing tests. Use `origin/main` when the pull request targets
`main`, or `origin/release-X.Y` when targeting a maintenance branch (`main`
branches into `release-X.Y` once `X.Y.0` is released):

```shell
clang-format -i <changed-files>
./bin/check-log-annotations
CB_TIDY_DIFF_BASE=origin/main ./bin/check-clang-tidy
ruby bin/check-commit-history.rb --base origin/main
```

### Debugging CI Failures

Test workflows (`tests.yml`, `sanitizers.yml`, `build.yml`, `big-endian.yml`)
default `TEST_LOG_LEVEL` to `debug`. When a CI failure needs full wire and
protocol logs, re-run the workflow with GitHub Actions debug logging enabled
(`runner.debug == '1'`). That switches `TEST_LOG_LEVEL` to `trace`:

- **GitHub UI:** open the run, select **Re-run jobs**, and check **Enable debug logging**.
- **GitHub CLI:** `gh run rerun <run-id> --failed --debug`
