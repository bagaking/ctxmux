# Local artifact and release boundary

See [0.1.1 release notes](releases/0.1.1.md) for the current product, SDK and
protocol versions. A local version pin does not publish a release.

## Current scope

Ctxmux can produce a local, content-addressed consumer set from one clean Git
commit. This is packaging evidence, not a registry or hosted release. The
command does not publish an npm package, crate, Git ref, GitHub Release, global
installation, or downloaded binary.

Run from the repository root with an output directory that does not already
exist:

```bash
npm run build:local-artifacts -- <output-directory>
```

The command fails before building when the canonical Git worktree is dirty. It
neutralizes ambient Git, npm, Cargo-target and Rust-flag overrides, builds the
two Rust binaries with the locked release profile, builds and packs the existing
`@ctxmux/sdk` workspace, and then rechecks the same clean source identity before
publishing the output directory.

The producer owns `CARGO_ENCODED_RUSTFLAGS`: it removes ambient Rust flags,
target-specific flag overrides and compiler-selection aliases, and explicitly
disables configured compiler wrappers. Probes and Cargo use the same PATH-selected
`rustc`. Each invocation builds the two named binaries for that compiler's host
target in a fresh producer-owned directory and copies only those actual outputs.
Cargo target and output-directory configuration cannot redirect that copy to an
old default-target binary with the same printed version. The temporary build
cache is retired before publication; this source binding costs a fresh native
build's storage and compilation time. It changes no runtime resource policy.
The binary-printer/parser test uses this same fresh output owner and executes
the returned host-release paths; it cannot pass by reading an older default
debug binary. It retires only its own temporary build after the check.
The producer then remaps the resolved
checkout, user directory, Cargo cache, Rustup directory and actual compiler
sysroot and build directory to relative source/dependency/toolchain labels. Cache aliases are mapped
as well. More specific prefixes follow broader prefixes because rustc applies
[the last matching path remap](https://doc.rust-lang.org/rustc/remap-source-paths.html).
Arguments are encoded separately so spaces and equals signs in source paths
remain valid. These local prefixes are never added to the manifest. Source
filenames, line numbers and diagnostic context remain available under the
stable labels; the producer does not strip or edit compiled binaries.

Compiler remapping covers compiler-emitted source paths. A source literal or an
external tool that embeds a machine path needs its own owner correction; macOS
linker OSO paths also have separate linker semantics. Inspect the complete
produced binaries and SDK for environment information before accepting a
consumer artifact. A clean Git identity alone does not prove artifact privacy.

The output contains exactly:

```text
manifest.json
ctxmux-sdk-<sdk-version>.tgz
bin/ctxmux
bin/ctxmuxd
```

`manifest.json` binds the full Git commit and tree, commit time, clean-worktree
fact, ctxmux version, protocol generation, platform, architecture, Rust target,
release/locked build policy, Rust/Node/npm toolchain identity, SDK package
identity and entry/size bounds, and SHA-256, size, and canonical mode of every
artifact. The manifest is capped at 64 KiB; the SDK archive, unpacked SDK,
entry count, and each binary have checked ceilings. Output is staged and is
renamed into place only after all checks pass; an existing destination is never
merged with a new build.

## Independent local consumption

`npm run test:local-consumer` is the required public-consumer oracle. It makes
two artifact sets from the same clean identity and requires byte-identical
manifests and artifact hashes. It then creates a temporary directory outside
the checkout, copies only the produced tarball and binaries, and installs the
SDK with:

```bash
npm install --offline --ignore-scripts --no-package-lock --no-save <sdk-tarball>
```

The fixture keeps the consumer `package.json` unchanged, rejects installed
`file:` or `link:` dependencies, rejects symlinks and embedded absolute source
paths in the SDK, and creates no package lock. Its Node process may read only
the isolated consumer directory and may spawn child processes; it cannot read
the ctxmux checkout. From that boundary it starts the packaged daemon and uses
the packaged SDK to prove start, status, input, attach, retained replay,
Interrupt, and graceful Stop. The packaged CLI is version-checked and also
queries the same Run through the public protocol.

Consumers can use the same shape without saving a path dependency: install the
tarball into their chosen staging environment with `--no-save`, place the two
binaries in an application-owned directory, verify every manifest hash, and
pass the chosen daemon socket to `CtxmuxClient`. An activator that needs exact
spawn provenance passes one caller-owned inherited descriptor through
`ctxmuxd --readiness-fd <fd>` and accepts the socket only when its one readiness
record matches the public SDK hello instance. Daemon activation, installation
location, upgrade, logging, and cleanup policy remain consumer responsibilities;
this artifact set does not silently download or mutate global state.

## Determinism and platform meaning

The SDK tarball is required to be byte-reproducible for the bound source and npm
identity. Repeated assembly from one locked build must reproduce the complete
manifest and all hashes. Rust binaries are content-addressed for the declared
source, target, release profile, and Rust toolchain; ctxmux does not claim that
different toolchains, targets, linkers, SDKs, or build roots produce identical
binary bytes. Those unavoidable inputs are explicit instead of hidden behind a
generic “reproducible build” claim.

The manifest qualifies only its recorded `darwin` or `linux` platform,
architecture, Rust target, and Unix-socket transport. It is not a universal or
cross-compiled bundle, installer, compatibility layer, or remote backend.

### Linux runtime compatibility

A Linux x64 manifest identifies the target triple. The build host's linker
also selects versioned glibc symbols for **both** executables. A consumer
supporting glibc 2.34 can reject a package built on 2.39 before either program
prints its version. Even weak references such as `pidfd_spawnp` can introduce
a version requirement.

Build on a host compatible with the consumer's oldest supported environment.
Inspect the actual package on Linux with GNU binutils, using the consumer's
minimum in place of `2.34` below.

```bash
set -euo pipefail
minimum=2.34
for binary in "$package/bin/ctxmux" "$package/bin/ctxmuxd"; do
  required=$(LC_ALL=C readelf --version-info "$binary" |
    grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' | sort -Vu | tail -1)
  printf '%s requires %s\n' "$binary" "$required"
  test "$(printf '%s\n' "$required" "GLIBC_$minimum" | sort -V | tail -1)" = "GLIBC_$minimum"
done
```

This screens direct numeric glibc requirements. Validate the loader and
transitive libraries on the target hosts as well. Before activating a package,
run both version commands and exercise start, detach, reconnect, input and
Stop through the embedding client in a private Runtime. Retain the tested
manifest and hashes with the host's `getconf GNU_LIBC_VERSION`. If a build
fails this check, rebuild from the pinned source on a compatible toolchain and
requalify the resulting files. Keep the existing owner running throughout.

## Cold replacement across state formats

A consumer qualifies the client protocol, live handoff format and state
directory format separately before replacing a persistent Runtime. A matching
client protocol proves wire compatibility. The public
[lifetime contract](protocol.md#lifetime-and-persistent-mode) defines what cold
startup and planned live handoff each preserve. Record the source pin, the
installed artifact manifest and the executable identity of the serving daemon
separately. Use the serving executable to identify what users are running and
the selected candidate artifacts to establish release qualification.

A supported cold conversion can handle an older store with a one-time
converter. ctxmux owns the interpretation and conversion of its state format.
The consumer owns the upgrade decision, its Session and Provider state, and
activation. The consumer can automate conversion and verification after the
user approves a cold cutover. Account for active Runs before stopping the
outgoing daemon. Allow them to finish or obtain explicit approval to interrupt
them. A cold conversion recovers their committed history as interrupted
records. Resuming the work through its Provider is a separate consumer check.

A schema-6 to schema-12 change has three qualification cases.

1. Start and cold-reopen each version with its own state directory. Record the
   executable hashes, persistent Runtime UUID, Run IDs, dispositions, retained
   byte ranges and raw replay hashes. A cold restart creates a new daemon
   instance. A formerly running record is interrupted and has no live PID.
2. Convert a sealed, fully stopped schema-6 copy into a separate, previously
   absent destination using the selected package's daemon binary.

   ```bash
   ctxmuxd convert-state <stopped-schema-6-copy> <new-schema-12-directory>
   ```

   The destination must be outside the source and its parent must exist.
   The converter acquires the source Runtime lock, reads SQLite from a private
   copy, and publishes only a fully written and synced directory. Its JSON
   receipt reports the two schema versions, the Runtime ID, and counts for
   Runs, retained Raw bytes and copied checkpoint files. A failed conversion
   before publication leaves the destination absent. A parent sync failure
   after publication reports the destination as present with unconfirmed
   durability. Inspect that exact directory before retrying. Forced interruption
   can leave a private `.ctxmux-convert-*` directory in the destination parent.
   Remove that workspace after confirming the conversion process has exited.

   Verify the source seal, preserve Runtime and Run IDs,
   creation and retirement facts, retained ranges, original bytes and applicable
   reader checkpoints, and sync the new state before publishing it. Keep the
   original intact. Before the destination serves unrelated work, verify these
   facts through the selected daemon and public CLI at default budgets using a
   representative populated store. Create a fresh Run when there is budget,
   then cold-restart and verify the original and new identities and contents.
   Verify refusal for pre-existing destinations, invalid inputs and cross-format
   hot handoff. Keep failure receipts for insufficient space and interrupted
   conversion. Cold startup reconstructs terminal reading from the converted
   checkpoints and Raw bytes using the new incarnation's observation.

3. Qualify the real consumer against the converted copy independently on each
   target platform. Preserve the client's Session identity and Provider resume
   reference in its own store, and verify normal recovery from that store. An
   offline conversion witness qualifies only its recorded inputs and platform.

Retain the outgoing artifacts with the original state as the recovery pair.
Before cutover, a failed verification leaves the original pair eligible to
restart. After the new state accepts work, recovering the old pair also requires
accounting for the new work and any uncertain inputs. The converter ships as a
subcommand of the packaged daemon. The converter and consumer cutover must
qualify on the same selected package.

## Required hosted CI evidence

Qualify the candidate commit on the required macOS and Ubuntu workspace jobs
and the Ubuntu coverage job. Record the commit, job conclusions, and run URL
in the release task. The [CI run history](https://github.com/bagaking/ctxmux/actions/workflows/ci.yml)
shows the commit tested by each run. The [test strategy](testing-strategy.md#gate-topology)
defines nightly reliability and the release soak.

The [earlier audit](https://github.com/bagaking/ctxmux/actions/runs/31722805068)
recorded failures in the three required check steps after tmux installation.
Its annotations reported exit 1 on macOS and exit 101 on both Ubuntu jobs.
