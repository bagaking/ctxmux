import assert from "node:assert/strict";
import { getEventListeners, once } from "node:events";
import { chmod, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { type TestContext } from "node:test";

// Exercise the built public package, including its emitted declarations.
import {
  activateRuntime,
  CtxmuxActivationError,
  CtxmuxClient,
  defineRun,
  PROTOCOL_VERSION,
  type Attachment,
  type RuntimeActivation,
  type RuntimeActivationObservation,
  type RuntimeActivationPending,
} from "../dist/index.js";

const daemon = process.env.CTXMUXD_BIN;
if (daemon === undefined)
  throw new Error("CTXMUXD_BIN must identify the qualified native fixture");

async function until(
  predicate: () => boolean | Promise<boolean>,
): Promise<void> {
  const deadline = performance.now() + 5_000;
  while (!(await predicate())) {
    if (performance.now() >= deadline)
      throw new Error("fixture condition did not arrive");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

async function heldReadiness(context: TestContext, cancelInitial = false) {
  const directory = await mkdtemp(join(tmpdir(), "ctxmux-observation-"));
  const socketPath = join(directory, "runtime.sock");
  const release = join(directory, "release"),
    ready = join(directory, "ready");
  const executable = join(directory, "launch.mjs");
  await writeFile(
    executable,
    `#!${process.execPath}
import { spawn } from 'node:child_process';
import { existsSync, writeFileSync, writeSync } from 'node:fs';
const child = spawn(process.env.OBSERVATION_DAEMON, process.argv.slice(2), { stdio: ['ignore','ignore','inherit','pipe'] });
// SIGINT reaches the group. Observe the daemon's own exit before exiting.
process.on('SIGINT', () => {});
child.once('exit', code => process.exit(code ?? 1));
let receipt = Buffer.alloc(0);
child.stdio[3].on('data', chunk => {
  receipt = Buffer.concat([receipt, chunk]);
  if (!receipt.includes(10)) return;
  const split = Math.floor(receipt.length / 2);
  writeSync(3, receipt.subarray(0, split));
  process.stderr.write('readiness held\\n');
  writeFileSync(process.env.OBSERVATION_READY, String(child.pid));
  const timer = setInterval(() => {
    if (!existsSync(process.env.OBSERVATION_RELEASE)) return;
    clearInterval(timer); writeSync(3, receipt.subarray(split));
  }, 10);
});
`,
  );
  await chmod(executable, 0o700);
  let pending: RuntimeActivationPending | undefined;
  context.after(async () => {
    await pending?.shutdown();
    await rm(directory, { recursive: true, force: true });
  });
  await assert.rejects(
    activateRuntime({
      executable,
      socketPath,
      timeoutMs: cancelInitial ? 5_000 : 150,
      ...(cancelInitial ? { signal: AbortSignal.timeout(150) } : {}),
      env: {
        OBSERVATION_DAEMON: daemon!,
        OBSERVATION_READY: ready,
        OBSERVATION_RELEASE: release,
      },
    }),
    (error) => {
      if (!(error instanceof CtxmuxActivationError)) return false;
      pending = error.pending;
      return (
        pending !== undefined &&
        error.code ===
          (cancelInitial ? "observation_cancelled" : "readiness_timeout")
      );
    },
  );
  assert(pending);
  await until(async () =>
    readFile(ready).then(
      () => true,
      () => false,
    ),
  );
  return {
    directory,
    socketPath,
    pending,
    release: () => writeFile(release, "continue"),
  };
}

async function outputIncludes(
  attachment: Attachment,
  expected: string,
): Promise<void> {
  let text = attachment.snapshot.replay.chunks
    .map((chunk) => new TextDecoder().decode(chunk.data))
    .join("");
  const timer = setTimeout(() => attachment.close(), 5_000);
  try {
    while (!text.includes(expected)) {
      const event = await attachment.nextEvent();
      if (event === undefined)
        throw new Error(`output closed before ${expected}: ${text}`);
      if (event.type === "output")
        text += new TextDecoder().decode(event.chunk.data);
    }
  } finally {
    clearTimeout(timer);
  }
}

test(
  "one activation owner preserves two real Runs across independent cancellation and shared shutdown",
  { timeout: 15_000 },
  async (context) => {
    const fixture = await heldReadiness(context);
    const { pending } = fixture;
    const observed: RuntimeActivationObservation[] = [];
    const unsubscribe = pending.onObservation((value) => observed.push(value));
    assert.equal(
      observed.length,
      1,
      "late subscription immediately receives current facts",
    );
    assert.equal(observed[0]?.readiness, "pending");
    assert.match(observed[0]?.diagnostic ?? "", /readiness held/);
    const publicClient = new CtxmuxClient({ socketPath: fixture.socketPath });
    const shell = await publicClient.start(
      defineRun("/bin/sh", {
        args: [
          "-c",
          "printf 'shell-ready\\n'; while IFS= read -r line; do printf 'shell:%s\\n' \"$line\"; done",
        ],
        cwd: fixture.directory,
      }),
    );
    const server = await publicClient.start(
      defineRun(process.execPath, {
        args: [
          "-e",
          "process.stdout.write('server-ready\\n');process.stdin.on('data',b=>process.stdout.write('server:'+b))",
        ],
        cwd: fixture.directory,
      }),
    );
    const shellView = await publicClient.attach(shell.id),
      serverView = await publicClient.attach(server.id);
    context.after(() => {
      shellView.close();
      serverView.close();
    });
    await Promise.all([
      outputIncludes(shellView, "shell-ready"),
      outputIncludes(serverView, "server-ready"),
    ]);
    const survivor = pending.wait({ timeoutMs: 5_000 });
    for (let index = 0; index < 40; index++) {
      const controller = new AbortController();
      const cancelled = pending.wait({
        timeoutMs: 5_000,
        signal: controller.signal,
      });
      controller.abort();
      await assert.rejects(
        cancelled,
        (error) =>
          error instanceof CtxmuxActivationError &&
          error.code === "observation_cancelled" &&
          error.pending === pending,
      );
      assert.equal(getEventListeners(controller.signal, "abort").length, 0);
    }
    await Promise.all([
      shellView.input("during-cancel\n"),
      serverView.input("during-cancel\n"),
    ]);
    await Promise.all([
      outputIncludes(shellView, "shell:during-cancel"),
      outputIncludes(serverView, "server:during-cancel"),
    ]);
    let notifiedSelection: Promise<RuntimeActivation> | undefined;
    const stopWake = pending.onObservation((value) => {
      if (value.readiness === "published" && notifiedSelection === undefined)
        notifiedSelection = pending.wait({ timeoutMs: 5_000 });
    });
    await fixture.release();
    const selected = await survivor;
    assert.equal(await notifiedSelection, selected);
    assert.equal(
      selected.observation.selectedRuntime?.daemonInstanceId,
      selected.runtime.daemonInstanceId,
    );
    assert.equal(selected.observation.readiness, "published");
    assert.equal((await selected.client.status(shell.id)).pid, shell.pid);
    assert.equal((await selected.client.status(server.id)).pid, server.pid);
    await Promise.all([
      shellView.input("after-ready\n"),
      serverView.input("after-ready\n"),
    ]);
    await Promise.all([
      outputIncludes(shellView, "shell:after-ready"),
      outputIncludes(serverView, "server:after-ready"),
    ]);
    stopWake();
    unsubscribe();
    const count = observed.length;
    const exits: RuntimeActivationObservation[] = [];
    const stopExit = selected.onObservation((value) => exits.push(value));
    await selected.shutdown();
    await assert.rejects(
      pending.wait(),
      (error) =>
        error instanceof CtxmuxActivationError &&
        error.code === "readiness_closed",
    );
    assert.equal(pending.observation.shutdownRequested, true);
    assert.ok(pending.observation.childExit !== undefined);
    assert.ok(exits.some((value) => value.childExit !== undefined));
    assert.equal(observed.length, count, "unsubscribe releases this observer");
    await pending.shutdown();
    stopExit();
  },
);

test(
  "aborting initial activation retains the original child and late receipt",
  { timeout: 10_000 },
  async (context) => {
    const fixture = await heldReadiness(context, true);
    await fixture.release();
    const selected = await fixture.pending.wait({ timeoutMs: 5_000 });
    await selected.client.ping();
    assert.equal(selected.childPid, fixture.pending.childPid);
  },
);

test(
  "selection notifications cannot race an explicit shutdown into success",
  { timeout: 10_000 },
  async (context) => {
    const fixture = await heldReadiness(context);
    fixture.pending.onObservation((value) => {
      if (value.selectedRuntime !== undefined && !value.shutdownRequested)
        void fixture.pending.shutdown();
    });
    // Selection can reject before the release marker write resolves.
    await Promise.all([
      assert.rejects(
        fixture.pending.wait({ timeoutMs: 5_000 }),
        (error) =>
          error instanceof CtxmuxActivationError &&
          error.code === "readiness_closed",
      ),
      fixture.release(),
    ]);
    await fixture.pending.shutdown();
  },
);

for (const partial of [false, true]) {
  test(
    `runtimeInfo and activation cancel their own ${partial ? "partial" : "silent"} Hello reader`,
    { timeout: 5_000 },
    async (context) => {
      const directory = await mkdtemp(join(tmpdir(), "ctxmux-silent-"));
      const socketPath = join(directory, "runtime.sock");
      const sockets = new Set<Socket>();
      const server = createServer((socket) => {
        sockets.add(socket);
        socket.once("close", () => sockets.delete(socket));
        socket.resume();
        if (partial) socket.write('{"type":"hello"');
      });
      context.after(async () => {
        for (const socket of sockets) socket.destroy();
        await new Promise<void>((resolve) => server.close(() => resolve()));
        await rm(directory, { recursive: true, force: true });
      });
      server.listen(socketPath);
      await once(server, "listening");
      await assert.rejects(
        new CtxmuxClient({ socketPath }).runtimeInfo(AbortSignal.timeout(50)),
        { name: "AbortError" },
      );
      await until(() => sockets.size === 0);
      await assert.rejects(
        activateRuntime({
          executable: "/not-launched",
          socketPath,
          signal: AbortSignal.timeout(50),
          timeoutMs: 2_000,
        }),
        (error) =>
          error instanceof CtxmuxActivationError &&
          error.code === "observation_cancelled" &&
          error.pending === undefined,
      );
      await until(() => sockets.size === 0);
      assert.equal(server.listening, true);
    },
  );
}

test(
  "selection failure remains observable but a fresh exact Hello settles the same owner",
  { timeout: 5_000 },
  async (context) => {
    const directory = await mkdtemp(join(tmpdir(), "ctxmux-selection-"));
    const socketPath = join(directory, "runtime.sock"),
      release = join(directory, "release");
    const executable = join(directory, "launch.mjs");
    await writeFile(
      executable,
      `#!${process.execPath}
import { createServer } from 'node:net';
import { existsSync, writeSync } from 'node:fs';
const runtime = { daemonInstanceId:'11111111-1111-4111-8111-111111111111', runtimeId:'22222222-2222-4222-8222-222222222222', runtimeIdPersistence:'daemon', buildId:'observation-fixture', protocolGeneration:${PROTOCOL_VERSION}, platform:'macos', arch:'aarch64', capabilities:{} };
const socketPath = process.argv[process.argv.indexOf('--socket') + 1];
process.on('SIGINT', () => process.exit(0));
createServer(socket => socket.once('data', () => socket.write(JSON.stringify({type:'hello', runtime:{...runtime, daemonInstanceId:existsSync(process.env.OBSERVATION_RELEASE) ? runtime.daemonInstanceId : '33333333-3333-4333-8333-333333333333'}})+'\\n'))).listen(socketPath, () => writeSync(3, JSON.stringify({schema:'ctxmux.daemon-ready.v1', daemon_instance:runtime.daemonInstanceId})+'\\n'));
`,
    );
    await chmod(executable, 0o700);
    let pending: RuntimeActivationPending | undefined;
    context.after(async () => {
      await pending?.shutdown();
      await rm(directory, { recursive: true, force: true });
    });
    await assert.rejects(
      activateRuntime({
        executable,
        socketPath,
        timeoutMs: 2_000,
        env: { OBSERVATION_RELEASE: release },
      }),
      (error) => {
        if (!(error instanceof CtxmuxActivationError)) return false;
        pending = error.pending;
        return error.code === "readiness_mismatch" && pending !== undefined;
      },
    );
    assert(pending);
    const snapshots: RuntimeActivationObservation[] = [];
    pending.onObservation((value) => snapshots.push(value));
    assert.equal(snapshots[0]?.readiness, "published");
    assert.equal(snapshots[0]?.readinessFailure, undefined);
    assert.equal(snapshots[0]?.selectionFailure?.code, "readiness_mismatch");
    await writeFile(release, "continue");
    const selected = await pending.wait({ timeoutMs: 2_000 });
    assert.equal(selected.observation.selectionFailure, undefined);
    assert.equal(
      pending.observation.selectedRuntime?.daemonInstanceId,
      selected.runtime.daemonInstanceId,
    );
    const cancelled = new AbortController();
    cancelled.abort();
    await assert.rejects(
      pending.wait({ signal: cancelled.signal }),
      (error) =>
        error instanceof CtxmuxActivationError &&
        error.code === "observation_cancelled",
    );
    assert.equal(selected.observation.selectionFailure, undefined);
  },
);
