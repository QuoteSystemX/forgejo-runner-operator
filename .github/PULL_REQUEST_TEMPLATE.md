<!--
Title: type(scope): what changed. For example: fix(runner): stop the pod of a cancelled job
It becomes the release note: one subject, the scope always named, under about 70 characters.
The types and what each does to the version: docs/development.md, "Pull requests".
Delete the comments and the sections that do not apply.
This repository is public: no tokens, internal addresses or cluster settings here or in the logs you paste.
-->

## What does this PR do?

<!-- What was wrong or missing, what works now, and why this approach. -->

## Related Issue

<!-- "Closes #123", or "none". -->

## Type of Change

- [ ] Bug fix
- [ ] New feature
- [ ] Refactor (no behavior change)
- [ ] Documentation
- [ ] Tests
- [ ] CI / infrastructure
- [ ] Dependencies

## Changes Made

<!-- By package, with paths. -->

-

**On upgrade:** <!-- what a user has to change, whether the CRDs change, how to roll back; or "nothing changes" -->

## How to Test

<!-- The commands. For a bug: the test that fails without the fix. -->

1.

## Checklist

<!-- Tick only what was really done. Leave the rest empty and say why. -->

- [ ] `make test` and `make lint` pass
- [ ] New behavior has a test; a bug fix has a test that fails without it
- [ ] The CRDs and the chart are regenerated after a change in `api/`
- [ ] `docs/` describes the change
- [ ] An independent review was done and its findings are settled

**Known limits and risks:** <!-- or "none" -->

## AI Disclosure

**AI tool used:** <!-- e.g. Claude Code, or "none" -->

**Approach:** <!-- how it was used, who reviewed -->
