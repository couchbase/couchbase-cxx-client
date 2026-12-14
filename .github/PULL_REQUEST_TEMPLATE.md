<!-- Link the GitHub issue (`Fixes #123`) or Jira ticket (`Fixes [CXXCBC-NNNN](https://jira.issues.couchbase.com/browse/CXXCBC-NNNN)`), when applicable. -->

## Problem

<!-- What breaks or is missing, and how an application hits it. -->

## Change

<!-- Summary of behaviour changes and key code paths. -->

## Verification

<!-- Test cases or checks that establish the behaviour (omit pass/fail counts). -->

## Checklist

<!-- See CONTRIBUTING.md for commit and pull-request standards. -->

- [ ] Commits are rebase-merge-ready: single commit for one logical change, or separate logical layers with no intra-PR self-churn.
- [ ] Commit messages have an imperative subject (`CXXCBC-NNNN:` when a Jira ticket exists) and `Motivation` / `Modifications` / `Results` wrapped at 72 columns.
- [ ] Touched C++ files are formatted (`clang-format -i`) and relevant tests pass locally.
