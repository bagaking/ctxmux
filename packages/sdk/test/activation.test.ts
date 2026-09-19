import assert from "node:assert/strict";
import {
  execFile as execFileCallback,
  spawn,
  type ChildProcess,
} from "node:child_process";
import { once } from "node:events";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { promisify } from "node:util";
import test from "node:test";

import {
  Attachment,
  CtxmuxActivationConflictError,
  CtxmuxActivationError,
  CtxmuxActivationLaunchError,
  CtxmuxActivationOwnershipError,
  CtxmuxActivationReadinessError,
  CtxmuxActivationTargetError,
  CtxmuxClient,
  activateRuntime,
  defineRun,
  type RuntimeActivation,
  type RuntimeActivationPending,
} from "../src/index.ts";

const execFile = promisify(execFileCallback);
const repositoryRoot = resolve(import.meta.dirname, "../../..");
const daemonBinary =
  process.env.CTXMUXD_BIN ?? join(repositoryRoot, "target/debug/ctxmuxd");
const fixtureBinary = process.env.CTXMUX_FIXTURE_BIN;
if (fixtureBinary === undefined) {
  throw new Error(
    "Run SDK process tests through the repository test:e2e command, which builds their fixture executable",
  );
}
const testTimeScale = readTestTimeScale();

/**
 * Mirror ctxmux-test-support::scaled for TypeScript waits.
 *
 * Only budgets that bound how long a wanted outcome may take go through this
 * helper. A deadline whose elapsing is the assertion (the timeout-launcher
 * case below) stays literal.
 */
function scaled(baseMs: number): number {
  const value = baseMs * testTimeScale;
  return Number.isSafeInteger(value) ? value : Number.MAX_SAFE_INTEGER;
}

function readTestTimeScale(): number {
  const raw = process.env.CTXMUX_TEST_TIME_SCALE;
  if (raw === undefined) return 1;
  if (!/^\+?\d+$/u.test(raw)) {
    throw new Error(
      `CTXMUX_TEST_TIME_SCALE must be an unsigned integer, got ${JSON.stringify(raw)}`,
    );
  }
  const parsed = Number(raw);
  if (!Number.isSafeInteger(parsed)) {
    throw new Error(
      `CTXMUX_TEST_TIME_SCALE is too large for a safe JavaScript integer, got ${JSON.stringify(raw)}`,
    );
  }
  return Math.max(parsed, 1);
}

test(
  "activation starts one Runtime, detaches a Run, and reconnects with replay",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const socketPath = join(directory, "ctxmux.sock");
    let activation: RuntimeActivation | undefined;
    context.after(async () => {
      await shutdownOwned(activation);
    });

    activation = await activateRuntime({
      executable: daemonBinary,
      socketPath,
      timeoutMs: scaled(5_000),
      childDisposition: { mode: "detached", stderr: "pipe" },
      env: { CTXMUX_ACTIVATION_TEST: "one" },
    });
    assert.equal(activation.spawned, true);
    assert.ok(activation.childPid !== undefined && activation.childPid > 0);

    const run = await activation.client.start(
      defineRun("/bin/sh", {
        args: [
          "-c",
          "printf 'ACTIVATION_REPLAY\\n'; while IFS= read -r line; do printf 'ACTIVATION:%s\\n' \"$line\"; done",
        ],
        cwd: directory,
      }),
    );
    const firstAttachment = await activation.client.attach(run.id);
    await waitForOutput(firstAttachment, "ACTIVATION_REPLAY");
    firstAttachment.close();
    await waitForNoAttachments(activation.client, run.id);

    await activation.dispose();
    assert.equal(activation.disposed, true);
    assert.equal(
      await activation.client.status(run.id).then((value) => value.state.type),
      "running",
    );

    const reconnected = new CtxmuxClient({ socketPath });
    const secondAttachment = await reconnected.attach(run.id);
    const replay = replayText(secondAttachment);
    assert.match(replay, /ACTIVATION_REPLAY/);
    await secondAttachment.input("reconnected\n");
    await waitForOutput(secondAttachment, "ACTIVATION:reconnected");
    secondAttachment.close();
  },
);

test(
  "SDK shutdown waits for the daemon to reap a TERM-ignoring Run and persist its exit",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(context, "ctxmux-sdk-shutdown-");
    const stateDir = join(directory, "state");
    const socketPath = join(directory, "ctxmux.sock");
    const options = { executable: daemonBinary, socketPath, stateDir };
    const activation = await activateRuntime(options);
    context.after(() => shutdownOwned(activation));

    const run = await startTermIgnoringRun(activation.client);
    assert.ok(run.pid);
    const pid = run.pid;
    assert.equal(processIsRunning(pid), true);

    await activation.shutdown();
    assert.equal(processIsRunning(pid), false, "native child was reaped");
    assert.deepEqual(activation.observation.childExit, {
      code: 0,
      signal: null,
    });

    const replacement = await activateRuntime(options);
    context.after(() => shutdownOwned(replacement));
    const retained = await replacement.client.attach(run.id);
    try {
      assert.equal(retained.snapshot.run.state.type, "exited");
      assert.match(replayText(retained), /SHUTDOWN_READY/u);
    } finally {
      retained.close();
    }
  },
);

test(
  "live compatible Runtime is reused and incompatible requirements fail closed",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const socketPath = join(directory, "ctxmux.sock");
    let owner: RuntimeActivation | undefined;
    context.after(async () => {
      await shutdownOwned(owner);
    });

    owner = await activateRuntime({
      executable: daemonBinary,
      socketPath,
      timeoutMs: scaled(5_000),
    });
    const reused = await activateRuntime({
      executable: "/does/not/need/to/be/used",
      socketPath,
      expectedRuntimeIdentity: owner.runtime,
      expectedBuildId: owner.runtime.buildId,
      requiredCapabilities: { "native.start": 1 },
      timeoutMs: scaled(1_000),
    });
    assert.equal(reused.spawned, false);
    assert.equal(reused.childPid, undefined);
    assert.deepEqual(reused.runtime, owner.runtime);
    await reused.dispose();
    await assert.rejects(
      reused.shutdown(),
      (error: unknown) =>
        error instanceof CtxmuxActivationOwnershipError &&
        error.code === "runtime_conflict",
    );

    const wrongIdentity = { ...owner.runtime, buildId: "ctxmuxd/other" };
    await assert.rejects(
      activateRuntime({
        executable: daemonBinary,
        socketPath,
        expectedRuntimeIdentity: wrongIdentity,
        timeoutMs: scaled(1_000),
      }),
      (error: unknown) =>
        error instanceof CtxmuxActivationConflictError &&
        error.reason === "identity_mismatch" &&
        error.actual?.daemonInstanceId === owner?.runtime.daemonInstanceId,
    );
    await assert.rejects(
      activateRuntime({
        executable: daemonBinary,
        socketPath,
        expectedBuildId: "ctxmuxd/other",
        timeoutMs: scaled(1_000),
      }),
      (error: unknown) =>
        error instanceof CtxmuxActivationConflictError &&
        error.reason === "build_mismatch" &&
        error.actual?.buildId === owner?.runtime.buildId,
    );
    await assert.rejects(
      activateRuntime({
        executable: daemonBinary,
        socketPath,
        requiredCapabilities: { "native.start": 2 },
        timeoutMs: scaled(1_000),
      }),
      (error: unknown) =>
        error instanceof CtxmuxActivationConflictError &&
        error.reason === "capability_mismatch" &&
        error.capability === "native.start" &&
        error.requiredVersion === 2 &&
        error.advertisedVersion === 1,
    );

    await owner.client.ping();
  },
);

test(
  "concurrent activators converge on one public Runtime",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const socketPath = join(directory, "ctxmux.sock");
    const activations = await Promise.all(
      Array.from({ length: 10 }, () =>
        activateRuntime({
          executable: daemonBinary,
          socketPath,
          timeoutMs: scaled(8_000),
        }),
      ),
    );
    context.after(async () => {
      for (const activation of activations) {
        await shutdownOwned(activation);
      }
    });

    const instances = new Set(
      activations.map((activation) => activation.runtime.daemonInstanceId),
    );
    assert.equal(instances.size, 1);
    assert.equal(
      activations.filter((activation) => activation.spawned).length,
      1,
    );
    const winner = activations.find((activation) => activation.spawned);
    assert.ok(winner);
    for (const activation of activations) {
      assert.deepEqual(activation.runtime, winner.runtime);
      await activation.client.ping();
    }
  },
);

test(
  "a stale Unix socket is replaced only by the daemon's guarded startup",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const socketPath = join(directory, "ctxmux.sock");
    await createStaleSocket(socketPath);
    assert.equal((await lstat(socketPath)).isSocket(), true);

    let activation: RuntimeActivation | undefined;
    context.after(async () => {
      await shutdownOwned(activation);
    });
    activation = await activateRuntime({
      executable: daemonBinary,
      socketPath,
      timeoutMs: scaled(5_000),
    });
    assert.equal(activation.spawned, true);
    await activation.client.ping();
    assert.equal((await lstat(socketPath)).isSocket(), true);
  },
);

test(
  "ordinary files, directories, and symlinks remain unchanged",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const ordinary = join(directory, "ordinary");
    await writeFile(ordinary, "do not replace\n");
    const nested = join(directory, "nested");
    await writeFile(nested, "symlink target\n");
    const link = join(directory, "link");
    await symlink(nested, link);
    const folder = join(directory, "folder");
    await mkdir(folder);

    for (const [path, kind] of [
      [ordinary, "ordinary_file"],
      [link, "symlink"],
      [folder, "directory"],
    ] as const) {
      const before = await lstat(path);
      await assert.rejects(
        activateRuntime({
          executable: daemonBinary,
          socketPath: path,
          timeoutMs: scaled(500),
        }),
        (error: unknown) =>
          error instanceof CtxmuxActivationTargetError &&
          error.code === "unsafe_target" &&
          error.targetKind === kind,
      );
      const after = await lstat(path);
      assert.equal(after.dev, before.dev);
      assert.equal(after.ino, before.ino);
      if (kind === "ordinary_file") {
        assert.equal(await readFile(path, "utf8"), "do not replace\n");
      }
    }
  },
);

test(
  "permission failures and incompatible live targets are not terminated",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const socketPath = join(directory, "ctxmux.sock");
    let owner: RuntimeActivation | undefined;
    context.after(async () => {
      await shutdownOwned(owner);
    });
    owner = await activateRuntime({
      executable: daemonBinary,
      socketPath,
      timeoutMs: scaled(5_000),
    });

    await chmod(socketPath, 0o000);
    try {
      await assert.rejects(
        activateRuntime({
          executable: daemonBinary,
          socketPath,
          timeoutMs: scaled(1_000),
        }),
        (error: unknown) =>
          error instanceof CtxmuxActivationTargetError &&
          error.code === "permission_denied" &&
          error.targetKind === "permission_denied",
      );
    } finally {
      await chmod(socketPath, 0o600);
    }
    await owner.client.ping();

    await assert.rejects(
      activateRuntime({
        executable: daemonBinary,
        socketPath,
        expectedBuildId: "ctxmuxd/unrelated",
        timeoutMs: scaled(1_000),
      }),
      (error: unknown) =>
        error instanceof CtxmuxActivationConflictError &&
        error.reason === "build_mismatch",
    );
    await owner.client.ping();
  },
);

test(
  "late partial readiness continues the same real owner across independent waits",
  {
    timeout: scaled(20_000),
  },
  async (context) => {
    const directory = await temporaryDirectory(context, "ctxmux-pending-");
    const socketPath = join(directory, "ctxmux.sock");
    const marker = join(directory, "partial");
    const release = join(directory, "release");
    const proxyPid = join(directory, "proxy-pid");
    const proxy = join(directory, "readiness-proxy.mjs");
    await writeFile(
      proxy,
      `
import { spawn } from "node:child_process";
import { appendFileSync, existsSync, writeFileSync, writeSync } from "node:fs";
appendFileSync(process.env.CTXMUX_PROXY_LAUNCHES, "launch\\n");
writeFileSync(process.env.CTXMUX_PROXY_PID, String(process.pid));
const child = spawn(process.env.CTXMUXD_REAL, process.argv.slice(2), {
  stdio: ["ignore", "ignore", "inherit", "pipe"],
});
// SIGINT reaches the group. Observe the daemon's own exit before exiting.
process.on("SIGINT", () => {});
child.once("exit", (code) => process.exit(code ?? 1));
let buffer = Buffer.alloc(0);
child.stdio[3].on("data", (chunk) => {
  buffer = Buffer.concat([buffer, chunk]);
  if (!buffer.includes(10)) return;
  const split = Math.floor(buffer.length / 2);
  writeSync(3, buffer.subarray(0, split));
  writeFileSync(process.env.CTXMUX_PROXY_MARKER, String(child.pid));
  const timer = setInterval(() => {
    if (!existsSync(process.env.CTXMUX_PROXY_RELEASE)) return;
    clearInterval(timer);
    writeSync(3, buffer.subarray(split));
  }, 10);
});
`,
    );
    const script = await launcher(
      directory,
      "proxy.sh",
      'exec "$CTXMUX_NODE" "$CTXMUX_PROXY" "$@"',
    );
    const launches = join(directory, "launches");
    let pending: RuntimeActivationPending | undefined;
    let unexpectedlySelected: RuntimeActivation | undefined;
    let unexpectedlySelectedPid: number | undefined;
    context.after(async () => {
      await pending?.shutdown();
      if (unexpectedlySelected?.spawned) await unexpectedlySelected.shutdown();
      if (unexpectedlySelectedPid !== undefined)
        killProcessGroup(unexpectedlySelectedPid);
    });
    await assert.rejects(
      activateRuntime({
        executable: fixtureBinary!,
        socketPath,
        timeoutMs: 500,
        env: {
          CTXMUX_FIXTURE_TMUX_SCRIPT: script,
          CTXMUX_NODE: process.execPath,
          CTXMUX_PROXY: proxy,
          CTXMUXD_REAL: daemonBinary,
          CTXMUX_PROXY_MARKER: marker,
          CTXMUX_PROXY_RELEASE: release,
          CTXMUX_PROXY_LAUNCHES: launches,
          CTXMUX_PROXY_PID: proxyPid,
        },
      }).then(async (value) => {
        unexpectedlySelected = value;
        unexpectedlySelectedPid = Number(await readFile(proxyPid, "utf8"));
        return value;
      }),
      (error: unknown) => {
        if (!(error instanceof CtxmuxActivationReadinessError)) return false;
        pending = error.pending;
        return error.code === "readiness_timeout" && pending !== undefined;
      },
    );
    await waitForCondition(() => exists(marker));
    const nativePid = Number(await readFile(marker, "utf8"));
    assert.equal(processIsRunning(nativePid), true);
    const publicClient = new CtxmuxClient({ socketPath });
    const original = await publicClient.runtimeInfo();
    const run = await publicClient.start(
      defineRun("/bin/sh", {
        args: [
          "-c",
          "printf 'PENDING_READY\\n'; while IFS= read -r line; do printf 'OUT:%s\\n' \"$line\"; done",
        ],
      }),
    );
    const attachment = await publicClient.attach(run.id);
    context.after(() => attachment.close());
    await waitForOutput(attachment, "PENDING_READY");
    const longWait = pending!.wait({ timeoutMs: scaled(5_000) });
    await assert.rejects(
      pending!.wait({ timeoutMs: 50 }),
      (error: unknown) =>
        error instanceof CtxmuxActivationReadinessError &&
        error.pending === pending,
    );
    await attachment.input("during-pending\n");
    await waitForOutput(attachment, "OUT:during-pending");
    await writeFile(release, "continue");
    const activation = await longWait;
    assert.equal(activation.childPid, pending!.childPid);
    assert.equal(
      activation.runtime.daemonInstanceId,
      original.daemonInstanceId,
    );
    assert.equal(await pending!.wait(), activation);
    assert.equal(await readFile(launches, "utf8"), "launch\n");
    assert.equal((await activation.client.status(run.id)).pid, run.pid);
    await attachment.input("after-ready\n");
    await waitForOutput(attachment, "OUT:after-ready");
  },
);

test(
  "unconfirmed live activation is preserved and only explicit shutdown cleans owned startup",
  // This test drives four launchers in sequence, and each one's budget must
  // clear worst-case spawn latency rather than race it. Those budgets sum to
  // more than the 25s the other tests use, so the outer timeout is raised to
  // stay a backstop against a genuine hang instead of a second race.
  { timeout: scaled(60_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const unrelatedDirectory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-peer-",
    );
    const unrelatedSocket = join(unrelatedDirectory, "ctxmux.sock");
    let unrelated: RuntimeActivation | undefined;
    context.after(async () => {
      await shutdownOwned(unrelated);
    });
    unrelated = await activateRuntime({
      executable: daemonBinary,
      socketPath: unrelatedSocket,
      timeoutMs: scaled(5_000),
    });

    const timeoutSocket = join(directory, "timeout.sock");
    const pidFile = join(directory, "timeout.pid");
    const timeoutLauncher = await launcher(
      directory,
      "hang-launcher.sh",
      `echo $$ > "$CTXMUX_ACTIVATION_PID_FILE"
trap '' INT TERM
sleep 30`,
    );
    // Execute the existing build-owned fixture, then load this shell program
    // as data. A freshly created shebang inode can remain in interpreter loading
    // until activation legitimately kills it, before any PID marker exists.
    // The marker proves the deliberately non-ready launcher actually entered
    // its body; the original readiness and cleanup budgets remain unchanged.
    const pidWritten = waitForCondition(() => exists(pidFile));
    let pending: RuntimeActivationPending | undefined;
    context.after(async () => {
      await pending?.shutdown();
    });
    await assert.rejects(
      activateRuntime({
        executable: fixtureBinary,
        socketPath: timeoutSocket,
        timeoutMs: scaled(3_000),
        env: {
          CTXMUX_FIXTURE_TMUX_SCRIPT: timeoutLauncher,
          CTXMUX_ACTIVATION_PID_FILE: pidFile,
        },
      }),
      (error: unknown) => {
        if (!(error instanceof CtxmuxActivationReadinessError)) return false;
        pending = error.pending;
        return error.code === "readiness_timeout" && pending !== undefined;
      },
    );
    await pidWritten;
    const timedOutPid = Number(await readFile(pidFile, "utf8"));
    assert.equal(pending?.childPid, timedOutPid);
    assert.equal(processIsRunning(timedOutPid), true);
    await pending!.dispose();
    assert.equal(pending!.disposed, true);
    assert.equal(processIsRunning(timedOutPid), true);
    await assert.rejects(
      pending!.wait({ timeoutMs: 50 }),
      (error: unknown) =>
        error instanceof CtxmuxActivationReadinessError &&
        error.pending === pending,
    );
    await pending!.shutdown();
    await waitForCondition(() => !processIsRunning(timedOutPid));
    assert.equal(await exists(timeoutSocket), false);
    await unrelated.client.ping();

    const crashSocket = join(directory, "crash.sock");
    const crashLauncher = await launcher(
      directory,
      "crash-launcher.sh",
      "printf 'launcher failed\\n' >&2\nexit 23",
    );
    // Same startup race as the budget above, seen from the other side. The
    // crash itself is detected correctly and fast — `exit` arrives ~180ms in on
    // a warm machine — but spawning this launcher has been measured taking
    // 2.0-2.6s under load, and a crash reported after the deadline loses to the
    // timeout. That produced `readiness_timeout` instead of `launcher_exited`
    // once every few runs, which reads like a logic bug in the crash path and is
    // not one. The budget must clear worst-case spawn latency so the assertion
    // is about which error the crash produces, never about who won the race.
    await assert.rejects(
      activateRuntime({
        executable: fixtureBinary,
        env: { CTXMUX_FIXTURE_TMUX_SCRIPT: crashLauncher },
        socketPath: crashSocket,
        timeoutMs: scaled(10_000),
      }),
      (error: unknown) =>
        error instanceof CtxmuxActivationLaunchError &&
        error.code === "launcher_exited" &&
        error.exitCode === 23 &&
        error.stderr?.includes("launcher failed") === true,
    );
    assert.equal(await exists(crashSocket), false);
    await unrelated.client.ping();

    const mismatchSocket = join(directory, "mismatch.sock");
    const mismatchLauncher = await launcher(
      directory,
      "mismatch-launcher.sh",
      `printf '%s\\n' '{"schema":"ctxmux.daemon-ready.v1","daemon_instance":"00000000-0000-4000-8000-000000000000"}' >&3
exec 3>&-
socket=''
while [ "$#" -gt 0 ]; do
  if [ "$1" = "--socket" ]; then socket="$2"; shift 2; else shift; fi
done
exec "$CTXMUXD_REAL" --socket "$socket"`,
    );
    await assert.rejects(
      activateRuntime({
        executable: fixtureBinary,
        socketPath: mismatchSocket,
        timeoutMs: scaled(5_000),
        env: {
          CTXMUX_FIXTURE_TMUX_SCRIPT: mismatchLauncher,
          CTXMUXD_REAL: daemonBinary,
        },
      }),
      (error: unknown) => {
        if (!(error instanceof CtxmuxActivationReadinessError)) return false;
        pending = error.pending;
        return (
          error.code === "readiness_mismatch" &&
          error.readinessKind === "mismatch" &&
          error.readinessInstance === "00000000-0000-4000-8000-000000000000" &&
          error.runtimeInstance !== undefined &&
          pending !== undefined
        );
      },
    );
    const mismatched = new CtxmuxClient({ socketPath: mismatchSocket });
    await mismatched.ping();
    await assert.rejects(
      pending!.wait({ timeoutMs: scaled(1_000) }),
      (error: unknown) =>
        error instanceof CtxmuxActivationReadinessError &&
        error.code === "readiness_mismatch" &&
        error.pending === pending,
    );
    const mismatchedRun = await startTermIgnoringRun(mismatched);
    assert.ok(mismatchedRun.pid);
    await pending!.shutdown();
    assert.deepEqual(pending!.observation.childExit, { code: 0, signal: null });
    assert.equal(processIsRunning(mismatchedRun.pid), false);
    await waitForCondition(() => !processIsRunning(pending!.childPid!));
    assert.equal(await exists(mismatchSocket), false);
    await unrelated.client.ping();
  },
);

test(
  "explicit pending shutdown cannot select a concurrent Runtime winner",
  { timeout: scaled(15_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-pending-shutdown-",
    );
    const socketPath = join(directory, "ctxmux.sock");
    const script = await launcher(directory, "pending.sh", "sleep 30");
    let pending: RuntimeActivationPending | undefined;
    let winner: RuntimeActivation | undefined;
    context.after(async () => {
      await pending?.shutdown();
      await winner?.shutdown();
    });
    await assert.rejects(
      activateRuntime({
        executable: fixtureBinary!,
        socketPath,
        timeoutMs: 500,
        env: { CTXMUX_FIXTURE_TMUX_SCRIPT: script },
      }),
      (error: unknown) => {
        if (!(error instanceof CtxmuxActivationReadinessError)) return false;
        pending = error.pending;
        return error.code === "readiness_timeout" && pending !== undefined;
      },
    );
    const continuation = pending!.wait({ timeoutMs: scaled(5_000) });
    const rejection = assert.rejects(
      continuation,
      (error: unknown) =>
        error instanceof CtxmuxActivationReadinessError &&
        error.code === "readiness_closed" &&
        error.pending === undefined,
    );
    winner = await activateRuntime({
      executable: daemonBinary,
      socketPath,
      timeoutMs: scaled(5_000),
    });
    await pending!.shutdown();
    await rejection;
    await winner.client.ping();
    assert.equal(processIsRunning(winner.childPid!), true);
  },
);

test(
  "a crashed launcher with no winner is reported without spending the deadline",
  { timeout: scaled(40_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const crashLauncher = await launcher(
      directory,
      "deadline-crash-launcher.sh",
      "printf 'launcher failed\\n' >&2\nexit 23",
    );

    // The sibling crash assertion above proves *which* error a crash produces.
    // This one proves *when*: the search for a concurrent winner used to run to
    // the caller's deadline whenever the socket path stayed absent, so a
    // launcher that died in milliseconds was reported only once the whole
    // budget had elapsed — a default activation turned a 200ms fact into a 30s
    // wait. The bound below is deliberately far above the measured cost
    // (0.5-1.0s) and far under the budget it guards, so it fails on the
    // regression rather than on scheduling noise.
    //
    // A literal budget is correct here: this asserts the deadline is NOT spent,
    // so scaling it would scale the very quantity under test.
    const generousBudget = 30_000;
    const started = performance.now();
    await assert.rejects(
      activateRuntime({
        executable: fixtureBinary,
        env: { CTXMUX_FIXTURE_TMUX_SCRIPT: crashLauncher },
        socketPath: join(directory, "deadline-crash.sock"),
        timeoutMs: generousBudget,
      }),
      (error: unknown) =>
        error instanceof CtxmuxActivationLaunchError &&
        error.code === "launcher_exited" &&
        error.exitCode === 23,
    );
    const elapsed = performance.now() - started;
    assert.ok(
      elapsed < scaled(10_000),
      `crashed launcher reported after ${Math.round(elapsed)}ms of a ${generousBudget}ms budget`,
    );
  },
);

test(
  "a crashed launcher is reported promptly even when a corpse socket is present",
  { timeout: scaled(40_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const socketPath = join(directory, "corpse.sock");
    const crashLauncher = await launcher(
      directory,
      "corpse-crash-launcher.sh",
      "printf 'launcher failed\\n' >&2\nexit 23",
    );

    // The sibling test above covers only an absent path, because the path it
    // names is never created. That left the more common shape uncovered: a
    // daemon killed without unlinking leaves a socket file behind, so the next
    // activation sees a path that exists. Connecting to it is *refused*, which
    // means nothing is listening — but the winner search used to treat any
    // present path as a winner mid-handshake and promote itself to the caller's
    // full deadline. The stall then scaled with the budget (a 5s budget took
    // 5002ms, a default 30s one took ~30s) on a realistic compound failure.
    await createStaleSocket(socketPath);
    assert.equal((await lstat(socketPath)).isSocket(), true);

    // A literal budget is correct here for the same reason as the sibling test:
    // this asserts the deadline is NOT spent, so scaling it would scale the very
    // quantity under test.
    const generousBudget = 30_000;
    const started = performance.now();
    await assert.rejects(
      activateRuntime({
        executable: fixtureBinary,
        env: { CTXMUX_FIXTURE_TMUX_SCRIPT: crashLauncher },
        socketPath,
        timeoutMs: generousBudget,
      }),
      (error: unknown) =>
        error instanceof CtxmuxActivationLaunchError &&
        error.code === "launcher_exited" &&
        error.exitCode === 23,
    );
    const elapsed = performance.now() - started;
    assert.ok(
      elapsed < scaled(10_000),
      `crashed launcher with a corpse socket reported after ${Math.round(elapsed)}ms of a ${generousBudget}ms budget`,
    );
  },
);

test(
  "a pending observation does not keep its consumer alive or kill its delayed daemon",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(context, "ctxmux-pending-exit-");
    const socketPath = join(directory, "ctxmux.sock");
    const release = join(directory, "release");
    const script = await launcher(
      directory,
      "delayed.sh",
      `
while [ ! -f "$CTXMUX_PENDING_RELEASE" ]; do sleep 0.01; done
exec "$CTXMUXD_REAL" "$@"`,
    );
    const sourcePath = join(repositoryRoot, "packages/sdk/src/index.ts");
    const source = `
import { activateRuntime, CtxmuxActivationError } from ${JSON.stringify(sourcePath)};
try {
  await activateRuntime({
    executable: process.env.CTXMUX_FIXTURE_BIN,
    socketPath: process.env.CTXMUX_PENDING_SOCKET, timeoutMs: 500,
  });
  throw new Error("unexpected readiness before release");
} catch (error) {
  if (!(error instanceof CtxmuxActivationError) || !error.pending) throw error;
  console.log(JSON.stringify({ pid: error.pending.childPid }));
  await error.pending.dispose();
}`;
    const result = await execFile(
      process.execPath,
      ["--import", "tsx", "--input-type=module", "--eval", source],
      {
        cwd: repositoryRoot,
        timeout: scaled(5_000),
        env: {
          ...process.env,
          CTXMUX_FIXTURE_BIN: fixtureBinary!,
          CTXMUX_FIXTURE_TMUX_SCRIPT: script,
          CTXMUX_PENDING_RELEASE: release,
          CTXMUXD_REAL: daemonBinary,
          CTXMUX_PENDING_SOCKET: socketPath,
        },
      },
    );
    const { pid } = JSON.parse(result.stdout.trim()) as { pid: number };
    context.after(async () => {
      killProcessGroup(pid);
      await waitForCondition(() => !processIsRunning(pid));
    });
    assert.equal(processIsRunning(pid), true);
    await writeFile(release, "continue");
    const client = new CtxmuxClient({ socketPath });
    await waitForCondition(async () => {
      try {
        await client.ping();
        return true;
      } catch {
        return false;
      }
    });
    const run = await client.start(
      defineRun("/bin/sh", {
        args: ["-c", "printf 'AFTER_OBSERVER_EXIT\\n'; sleep 30"],
      }),
    );
    const attachment = await client.attach(run.id);
    context.after(() => attachment.close());
    await waitForOutput(attachment, "AFTER_OBSERVER_EXIT");
    assert.equal(processIsRunning(pid), true);
  },
);

test(
  "a clean consumer process can exit while its daemon-owned Run survives",
  { timeout: scaled(25_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-activation-",
    );
    const socketPath = join(directory, "ctxmux.sock");
    const sourcePath = join(repositoryRoot, "packages/sdk/src/index.ts");
    const childSource = `
import { activateRuntime, defineRun } from ${JSON.stringify(sourcePath)};
const activation = await activateRuntime({
  executable: process.env.CTXMUXD_BIN,
  socketPath: process.env.CTXMUX_ACTIVATION_SOCKET,
  timeoutMs: ${scaled(8_000)},
});
const run = await activation.client.start(defineRun("/bin/sh", {
  args: ["-c", "printf 'CHILD_REPLAY\\\\n'; while IFS= read -r line; do printf 'CHILD:%s\\\\n' \\\"$line\\\"; done"],
}));
console.log(JSON.stringify({
  runId: run.id,
  daemonPid: activation.childPid,
  daemonInstanceId: activation.runtime.daemonInstanceId,
}));
await activation.dispose();
`;
    const result = await execFile(
      process.execPath,
      ["--import", "tsx", "--input-type=module", "--eval", childSource],
      {
        cwd: repositoryRoot,
        env: {
          ...process.env,
          CTXMUXD_BIN: daemonBinary,
          CTXMUX_ACTIVATION_SOCKET: socketPath,
        },
      },
    );
    const record = JSON.parse(result.stdout.trim()) as {
      readonly runId: string;
      readonly daemonPid: number;
      readonly daemonInstanceId: string;
    };
    assert.ok(record.daemonPid > 0);
    assert.notEqual(record.runId, "");

    const fresh = new CtxmuxClient({ socketPath });
    const attachment = await fresh.attach(record.runId);
    await waitForOutput(attachment, "CHILD_REPLAY");
    await attachment.input("later\n");
    await waitForOutput(attachment, "CHILD:later");
    attachment.close();
    assert.equal(
      (await fresh.runtimeInfo()).daemonInstanceId,
      record.daemonInstanceId,
    );

    killProcessGroup(record.daemonPid);
    await waitForCondition(() => !processIsRunning(record.daemonPid));
  },
);

async function temporaryDirectory(
  context: test.TestContext,
  prefix: string,
): Promise<string> {
  const directory = await mkdtemp(join(tmpdir(), prefix));
  context.after(async () => {
    await rm(directory, { recursive: true, force: true });
  });
  return directory;
}

async function launcher(
  directory: string,
  name: string,
  body: string,
): Promise<string> {
  const path = join(directory, name);
  await writeFile(path, `#!/bin/sh\nset -eu\n${body}\n`);
  return path;
}

async function createStaleSocket(socketPath: string): Promise<void> {
  const child = spawn(
    process.execPath,
    [
      "--input-type=module",
      "--eval",
      `import { createServer } from "node:net";
const server = createServer();
server.listen(process.env.CTXMUX_STALE_SOCKET, () => process.stdout.write("ready\\n"));
setInterval(() => {}, 1000);`,
    ],
    {
      env: { ...process.env, CTXMUX_STALE_SOCKET: socketPath },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  assert.ok(child.stdout);
  await waitForStreamText(child.stdout, "ready");
  child.kill("SIGKILL");
  await waitForExit(child);
}

async function waitForStreamText(
  stream: NodeJS.ReadableStream,
  expected: string,
): Promise<void> {
  let content = "";
  await new Promise<void>((resolvePromise, reject) => {
    const onData = (chunk: Buffer | string): void => {
      content += typeof chunk === "string" ? chunk : chunk.toString("utf8");
      if (content.includes(expected)) {
        stream.off("data", onData);
        stream.off("error", onError);
        resolvePromise();
      }
    };
    const onError = (error: Error): void => {
      stream.off("data", onData);
      reject(error);
    };
    stream.on("data", onData);
    stream.once("error", onError);
  });
}

async function waitForExit(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return;
  await once(child, "exit");
}

async function shutdownOwned(
  activation: RuntimeActivation | undefined,
): Promise<void> {
  if (activation?.spawned === true) {
    await activation.shutdown().catch(() => {});
  }
}

async function waitForNoAttachments(
  client: CtxmuxClient,
  runId: string,
): Promise<void> {
  await waitForCondition(
    async () => (await client.status(runId)).attachments === 0,
  );
}

async function startTermIgnoringRun(client: CtxmuxClient) {
  const run = await client.start(
    defineRun(process.execPath, {
      args: [
        "-e",
        `for (const signal of ["SIGHUP", "SIGINT", "SIGTERM"]) process.on(signal, () => {});
process.stdout.write("SHUTDOWN_READY");
setTimeout(() => process.exit(1), 10_000);`,
      ],
    }),
  );
  const attachment = await client.attach(run.id);
  try {
    await waitForOutput(attachment, "SHUTDOWN_READY");
  } finally {
    attachment.close();
  }
  return run;
}

async function waitForOutput(
  attachment: Attachment,
  expected: string,
): Promise<string> {
  let observed = replayText(attachment);
  const deadline = Date.now() + scaled(5_000);
  while (!observed.includes(expected)) {
    if (Date.now() > deadline) {
      throw new Error(
        `timed out waiting for ${expected}; observed ${observed}`,
      );
    }
    const event = await attachment.nextEvent();
    if (event === undefined) {
      throw new Error(`attachment closed before ${expected}`);
    }
    if (event.type === "output") {
      observed += Buffer.from(event.chunk.data).toString("utf8");
    } else if (event.type === "gap") {
      throw new Error(`unexpected output gap at ${event.latest_output_bytes}`);
    } else if (event.type === "exited") {
      throw new Error(`Run exited before ${expected}`);
    }
  }
  return observed;
}

function replayText(attachment: Attachment): string {
  return attachment.snapshot.replay.chunks
    .map((chunk) => Buffer.from(chunk.data).toString("utf8"))
    .join("");
}

async function waitForCondition(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = scaled(5_000),
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() <= deadline) {
    if (await predicate()) return;
    await delay(20);
  }
  throw new Error("observed condition did not become true before deadline");
}

async function exists(path: string): Promise<boolean> {
  try {
    await lstat(path);
    return true;
  } catch (error) {
    if (
      typeof error === "object" &&
      error !== null &&
      "code" in error &&
      error.code === "ENOENT"
    ) {
      return false;
    }
    throw error;
  }
}

function processIsRunning(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    if (
      typeof error === "object" &&
      error !== null &&
      "code" in error &&
      error.code === "ESRCH"
    ) {
      return false;
    }
    throw error;
  }
}

function killProcessGroup(pid: number): void {
  try {
    process.kill(-pid, "SIGINT");
  } catch (error) {
    if (
      typeof error === "object" &&
      error !== null &&
      "code" in error &&
      error.code === "ESRCH"
    ) {
      return;
    }
    process.kill(pid, "SIGINT");
  }
}

function delay(milliseconds: number): Promise<void> {
  return new Promise((resolvePromise) =>
    setTimeout(resolvePromise, milliseconds),
  );
}

test(
  "resource policy applies before effects and releases live slots without deleting history",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(context, "ctxmux-policy-");
    let activation: RuntimeActivation | undefined;
    context.after(async () => shutdownOwned(activation));
    activation = await activateRuntime({
      executable: daemonBinary,
      socketPath: join(directory, "sock"),
      resourceLimits: { live_runs: 2, creation_workers: 2 },
      env: { CTXMUX_RESOURCE_LIMITS: '{"live_runs":1}' },
      timeoutMs: scaled(5_000),
    });
    const client = activation.client;
    const spec = defineRun("/bin/sh", {
      args: ["-c", "sleep 60"],
      cwd: directory,
    });
    const first = await client.start(spec);
    const second = await client.start(spec);
    await assert.rejects(
      client.start(spec),
      (error: unknown) => (error as { code?: string }).code === "run_capacity",
    );
    await client.stop(await client.prepareStop(first.id));
    const third = await client.start(spec);
    assert.notEqual(third.id, first.id);
    const history = await client.list();
    assert.deepEqual(
      new Set(history.map((run) => run.id)),
      new Set([first.id, second.id, third.id]),
    );
    assert.notEqual((await client.status(first.id)).state.type, "running");
  },
);

test(
  "small hot cache preserves complete durable replay across cold restart",
  { timeout: scaled(30_000) },
  async (context) => {
    const directory = await temporaryDirectory(context, "ctxmux-small-cache-");
    const socketPath = join(directory, "sock");
    const stateDir = join(directory, "state");
    const resourceLimits = {
      hot_output_bytes: 64 * 1024,
      run_output_bytes: 64 * 1024,
    };
    let activation: RuntimeActivation | undefined;
    context.after(async () => shutdownOwned(activation));
    activation = await activateRuntime({
      executable: daemonBinary,
      socketPath,
      stateDir,
      resourceLimits,
      timeoutMs: scaled(5_000),
    });
    const expected = Buffer.from("0123456789abcdef".repeat(16 * 1024));
    const run = await activation.client.start(
      defineRun(process.execPath, {
        args: [
          "-e",
          'process.stdout.write("0123456789abcdef".repeat(16*1024))',
        ],
        cwd: directory,
      }),
    );
    const deadline = Date.now() + scaled(10_000);
    while (true) {
      const info = await activation.client.status(run.id);
      if (
        info.state.type !== "running" &&
        info.durable_output_bytes === expected.length
      ) {
        assert.ok(
          (await activation.client.list()).find((value) => value.id === run.id)!
            .retained_output_bytes <= resourceLimits.hot_output_bytes,
        );
        break;
      }
      assert.ok(
        Date.now() < deadline,
        "finite output drains under a small cache",
      );
      await delay(10);
    }
    for (let incarnation = 0; incarnation < 2; incarnation++) {
      const attached: Attachment = await activation.client.attach(run.id);
      const replay = Buffer.concat(
        attached.snapshot.replay.chunks.map((chunk) => Buffer.from(chunk.data)),
      );
      assert.equal(attached.snapshot.replay.truncated, false);
      assert.equal(attached.snapshot.replay.first_available_byte, 0);
      assert.deepEqual(replay, expected);
      attached.close();
      if (incarnation === 0) {
        await activation.shutdown();
        activation = await activateRuntime({
          executable: daemonBinary,
          socketPath,
          stateDir,
          resourceLimits,
          timeoutMs: scaled(5_000),
        });
        const recovered = await activation.client.status(run.id);
        assert.equal(recovered.latest_output_bytes, expected.length);
        assert.ok(
          (await activation.client.list()).find((value) => value.id === run.id)!
            .retained_output_bytes <= resourceLimits.hot_output_bytes,
        );
      }
    }
  },
);

test("removed handoff quotas fail before activation effects", async (context) => {
  const directory = await temporaryDirectory(context, "ctxmux-removed-policy-");
  const stateDir = join(directory, "state");
  for (const field of ["handoff_input_bytes", "handoff_diagnostic_bytes"]) {
    await assert.rejects(
      activateRuntime({
        executable: daemonBinary,
        socketPath: join(directory, "sock"),
        stateDir,
        resourceLimits: { hot_output_bytes: 8192, [field]: 1024 },
      }),
      (error: unknown) =>
        error instanceof TypeError &&
        error.message === `unknown resource limit ${field}`,
    );
    await assert.rejects(
      lstat(stateDir),
      (error: unknown) => (error as { code?: string }).code === "ENOENT",
    );
  }
});

test("invalid resource policy fails before creating a Runtime directory", async (context) => {
  const directory = await temporaryDirectory(context, "ctxmux-invalid-policy-");
  const stateDir = join(directory, "never-created");
  await assert.rejects(
    activateRuntime({
      executable: daemonBinary,
      socketPath: join(directory, "sock"),
      stateDir,
      resourceLimits: { database_bytes: 4097 },
    }),
    (error: unknown) =>
      error instanceof CtxmuxActivationLaunchError &&
      error.code === "launcher_exited" &&
      error.stderr?.includes("database_bytes must be a multiple") === true,
  );
  await assert.rejects(lstat(stateDir), { code: "ENOENT" });
});

test(
  "policy disk quota omission/null and explicit quota are real SDK/CLI owner facts",
  { timeout: scaled(30_000) },
  async (context) => {
    const directory = await temporaryDirectory(context, "ctxmux-policy-");
    const cliBinary =
      process.env.CTXMUX_BIN ?? join(repositoryRoot, "target/debug/ctxmux");
    const originalOutput = "original-policy-output";
    const originalBytes = Buffer.byteLength(originalOutput);
    for (const [name, resourceLimits] of [
      ["omitted", {}],
      [
        "null",
        {
          database_bytes: null,
          durable_replay_bytes: null,
          durable_run_output_bytes: null,
        },
      ],
      [
        "explicit",
        {
          database_bytes: 128 * 1024,
          durable_replay_bytes: 8192,
          durable_run_output_bytes: 4096,
        },
      ],
    ] as const) {
      const socketPath = join(directory, `${name}.sock`);
      const stateDir = join(directory, name);
      let activation: RuntimeActivation | undefined;
      context.after(async () => shutdownOwned(activation));
      activation = await activateRuntime({
        executable: daemonBinary,
        socketPath,
        stateDir,
        resourceLimits,
        timeoutMs: scaled(5_000),
      });
      const original = await activation.client.start(
        defineRun(process.execPath, {
          args: ["-e", "process.stdout.write(process.argv[1])", originalOutput],
          cwd: directory,
        }),
      );
      const deadline = Date.now() + scaled(5_000);
      while (
        (await activation.client.status(original.id)).durable_output_bytes !==
          originalBytes ||
        (await activation.client.status(original.id)).state.type === "running"
      ) {
        assert.ok(Date.now() < deadline);
        await delay(10);
      }
      for (let incarnation = 0; incarnation < 2; incarnation += 1) {
        let facts: Awaited<ReturnType<CtxmuxClient["observeStorage"]>> =
          await activation.client.observeStorage(original.id);
        // Compare the two clients after the terminal Run has released its hot
        // replay. Otherwise the second read can cross the archive transition.
        const archiveDeadline = Date.now() + scaled(5_000);
        while (
          facts.observation.memory_first_available_byte !== originalBytes
        ) {
          assert.ok(
            Date.now() < archiveDeadline,
            "terminal history is archived",
          );
          await delay(10);
          facts = await activation.client.observeStorage(original.id);
        }
        assert.equal(facts.observation.latest_output_bytes, originalBytes);
        assert.equal(
          facts.observation.persistence!.committed_output_bytes,
          originalBytes,
        );
        assert.equal(facts.observation.persistence!.first_failure, null);
        if (name === "explicit") {
          assert.equal(facts.observation.policy.database_bytes, 128 * 1024);
          assert.equal(facts.observation.policy.durable_replay_bytes, 8192);
          assert.equal(facts.observation.policy.durable_run_output_bytes, 4096);
        } else {
          assert.ok(
            facts.observation.policy.database_bytes > 384 * 1024 * 1024,
          );
          assert.ok(
            facts.observation.policy.durable_replay_bytes > 256 * 1024 * 1024,
          );
          assert.equal(
            facts.observation.policy.durable_run_output_bytes,
            facts.observation.policy.durable_replay_bytes,
          );
        }
        const { stdout } = await execFile(cliBinary, [
          "--socket",
          socketPath,
          "storage",
          original.id,
        ]);
        const cli = JSON.parse(stdout) as {
          observation: typeof facts.observation;
        };
        assert.deepEqual(cli.observation, facts.observation);
        const attached: Attachment = await activation.client.attach(
          original.id,
          0,
        );
        const bytes = Buffer.concat(
          attached.snapshot.replay.chunks.map((chunk) =>
            Buffer.from(chunk.data),
          ),
        );
        assert.equal(attached.snapshot.run.id, original.id);
        assert.equal(attached.snapshot.replay.first_available_byte, 0);
        assert.equal(bytes.toString(), originalOutput);
        attached.close();
        if (incarnation === 0) {
          await activation.shutdown();
          activation = await activateRuntime({
            executable: daemonBinary,
            socketPath,
            stateDir,
            resourceLimits,
            timeoutMs: scaled(5_000),
          });
        }
      }
      await activation.shutdown();
      activation = undefined;
    }
  },
);

test(
  "SDK forwards the daemon's database and WAL byte policy",
  { timeout: scaled(15_000) },
  async (context) => {
    const directory = await temporaryDirectory(
      context,
      "ctxmux-sdk-sqlite-policy-",
    );
    const databaseBytes = 64 * 1024 * 1024 + 512;
    const socketPath = join(directory, "ctxmux.sock");
    await assert.rejects(
      activateRuntime({
        executable: daemonBinary,
        socketPath,
        stateDir: join(directory, "small-wal-state"),
        resourceLimits: {
          database_bytes: databaseBytes,
          wal_checkpoint_bytes: 4096,
        },
      }),
      (error: unknown) =>
        error instanceof CtxmuxActivationLaunchError &&
        error.code === "launcher_exited" &&
        error.stderr?.includes(
          "startup epoch publication exceeds configured wal_checkpoint_bytes 4096",
        ) === true,
    );

    const walCheckpointBytes = 1024 * 1024;
    const activation = await activateRuntime({
      executable: daemonBinary,
      socketPath,
      stateDir: join(directory, "state"),
      resourceLimits: {
        database_bytes: databaseBytes,
        wal_checkpoint_bytes: walCheckpointBytes,
      },
    });
    context.after(() => shutdownOwned(activation));
    const run = await activation.client.start(
      defineRun("/bin/echo", { args: ["policy-applied"] }),
    );
    await waitForCondition(
      async () =>
        (await activation.client.status(run.id)).state.type === "exited",
    );
    const { observation } = await activation.client.observeStorage(run.id);
    assert.equal(observation.policy.database_bytes, databaseBytes);
    assert.equal(observation.policy.wal_checkpoint_bytes, walCheckpointBytes);
    await activation.shutdown();
  },
);

test(
  "fully evicted history attaches as an explicit empty window before and after cold restart",
  { timeout: scaled(20_000) },
  async (context) => {
    const directory = await temporaryDirectory(context, "ctxmux-empty-window-");
    const socketPath = join(directory, "sock");
    const stateDir = join(directory, "state");
    const resourceLimits = {
      hot_output_bytes: 1,
      run_output_bytes: 1,
      durable_replay_bytes: 1,
    };
    let activation: RuntimeActivation | undefined;
    context.after(async () => shutdownOwned(activation));
    activation = await activateRuntime({
      executable: daemonBinary,
      socketPath,
      stateDir,
      resourceLimits,
      timeoutMs: scaled(5_000),
    });
    const run = await activation.client.start(
      defineRun(process.execPath, {
        args: ["-e", 'process.stdout.write("abcdef")'],
        cwd: directory,
      }),
    );
    async function completed(id: string, bytes: number): Promise<void> {
      const deadline = Date.now() + scaled(5_000);
      while (true) {
        const info = await activation!.client.status(id);
        if (
          info.state.type !== "running" &&
          info.durable_output_bytes === bytes
        )
          return;
        assert.ok(Date.now() < deadline);
        await delay(10);
      }
    }
    await completed(run.id, 6);
    const newer = await activation.client.start(
      defineRun(process.execPath, {
        args: ["-e", 'process.stdout.write("z")'],
        cwd: directory,
      }),
    );
    await completed(newer.id, 1);
    for (let incarnation = 0; incarnation < 2; incarnation++) {
      const attachment: Attachment = await activation.client.attach(run.id);
      assert.equal(attachment.snapshot.replay.latest_output_bytes, 6);
      assert.equal(attachment.snapshot.replay.first_available_byte, 6);
      assert.equal(attachment.snapshot.replay.truncated, true);
      assert.deepEqual(attachment.snapshot.replay.chunks, []);
      attachment.close();
      if (incarnation === 0) {
        await activation.shutdown();
        activation = await activateRuntime({
          executable: daemonBinary,
          socketPath,
          stateDir,
          resourceLimits,
          timeoutMs: scaled(5_000),
        });
      }
    }
  },
);
