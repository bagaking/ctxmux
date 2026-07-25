# Persistence hardening Gate receipt

This receipt binds the post-archive persistence correction to a reconstructable
Git source tree. It is qualification evidence only: Feature and Task lifecycle
truth remains owned by Feature Tracker, and this file does not define a reusable
attestation format.

## Qualified source

- Feature: `f-227czdavj`
- Task: `T-002`
- Implementation commit: `21f0e4f901736b6143aa83c3c0ad845e37be7771`
- Implementation tree: `929660453226b4fbbbc3e6322711288e5ad5f54d`
- Parent commit: `53617f18238a7045e6491a8eb8e913d669e6cde8`
- Source status before the formal Gate: tracked worktree, index, and the
  non-ignored untracked set were empty (`git status --porcelain=v1` produced no
  output).

The following checkout locates the published counterpart of the tested source.
The original receipt and unredacted source remain in the private archive.

```sh
git switch --detach 21f0e4f901736b6143aa83c3c0ad845e37be7771
git rev-parse HEAD^{tree}
```

The second command must print
`929660453226b4fbbbc3e6322711288e5ad5f54d`.

## Formal Gate

- Command: `scripts/check.sh`
- Result: pass (exit 0)
- Execution platform: `Darwin arm64`
- Toolchain observations: `rustc 1.96.0`, `node v24.14.1`, `tmux 3.6b`
- Tracker Gate log SHA-256:
  `d3b7054da9c212e9e596b17d45ce4fed6a59576299af0f639b65b8036afdc8d9`

The ignored Tracker log contained exactly:

```text
project_type=non_ui
execution_root=.
workspace_mode=current_tree
execution_detail=current_tree uses the tracker root
result=pass
commands:
- scripts/check.sh => pass (0)
```

The Gate exercised the shared RunSpec validation, persistent insert invariant,
seven real persistence-recovery tests (including semantic corruption before
socket publication), the full Rust workspace, TypeScript validation and build,
public SDK/CLI end-to-end tests, and the smoke reliability lane.

## Evidence boundary

The Gate ran on the original clean checkout. This public snapshot preserves
the runtime implementation. Documentation and evidence metadata have
been redacted. The receipt records the earlier run and makes no new test claim.

It does not claim Ubuntu tmux 3.4 evidence, release readiness, performance
qualification, schema migration, salvage, tmux persistence, PID adoption, or
live PTY handoff. Those remain owned by their existing Features and Tasks.
