import assert from "node:assert/strict";
import { spawn, execFileSync, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { cp, mkdtemp, mkdir, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { createHash } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import { createConnection } from "node:net";
import test from "node:test";
import {
  CtxmuxClient,
  CtxmuxProtocolError,
  createOperationKey,
  type RunSpec,
} from "../dist/index.js";
const daemonPath = process.env.CTXMUXD_BIN,
  cliPath = process.env.CTXMUX_BIN;
if (!daemonPath || !cliPath)
  throw Error("select exact CTXMUXD_BIN and CTXMUX_BIN");
async function wait<T>(read: () => Promise<T | false>): Promise<T> {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const value = await read();
    if (value !== false) return value;
    await delay(10);
  }
  throw Error("original owner observation did not settle");
}
const sha = (bytes: Uint8Array) =>
  createHash("sha256").update(bytes).digest("hex");

test(
  "SDK and CLI seal original keys while retained Runs, healthy exec and cold state preserve exact identity",
  { timeout: 30_000 },
  async () => {
    const directory = await mkdtemp(
      join(tmpdir(), "ctxmux-retirement-public-"),
    );
    const socketPath = join(directory, "r.sock"),
      state = join(directory, "state");
    await mkdir(state, { mode: 0o700 });
    let daemon: ChildProcess | undefined,
      client = new CtxmuxClient({ socketPath });
    let liveRun: string | undefined;
    const receipt: Record<string, any> = {
      status: "incomplete",
      directory,
      checks: {},
      binaries: {
        daemon: sha(await readFile(daemonPath)),
        cli: sha(await readFile(cliPath)),
        sdk: sha(await readFile(new URL("../dist/client.js", import.meta.url))),
      },
    };
    async function startDaemon() {
      daemon = spawn(
        daemonPath!,
        ["--socket", socketPath, "--state-dir", state],
        { stdio: ["ignore", "ignore", "pipe"] },
      );
      let errors = "";
      daemon.stderr!.on("data", (part) => {
        errors += String(part);
      });
      await wait(async () => {
        if (daemon!.exitCode !== null) throw Error(errors);
        try {
          return await client.runtimeInfo();
        } catch {
          return false;
        }
      });
    }
    async function stopDaemon() {
      if (!daemon || daemon.exitCode !== null) return;
      const ended = once(daemon, "exit");
      daemon.kill("SIGINT");
      const [code, signal] = await ended;
      assert.equal(code, 0);
      assert.equal(signal, null);
    }
    const cli = (command: string, key: string) =>
      JSON.parse(
        execFileSync(cliPath!, ["--socket", socketPath, command, key], {
          encoding: "utf8",
        }),
      );
    const replay = async (id: string) => {
      const view = await client.attach(id);
      try {
        return Buffer.concat(
          view.snapshot.replay.chunks.map((c) => Buffer.from(c.data)),
        );
      } finally {
        view.close();
      }
    };
    const retired = createOperationKey("original unknown creation"),
      cliKey = createOperationKey("second exact CLI key");
    const spec: RunSpec = {
      program: "/bin/sh",
      args: ["-c", "stty -echo -onlcr; printf 'ready\\n'; exec /bin/cat"],
      cwd: directory,
      env: {},
      initial_size: { cols: 80, rows: 24 },
      declared_inputs: [],
    };
    try {
      await startDaemon();
      const original = await client.runtimeInfo();
      assert.equal(original.capabilities["services.creation_retirement"], 1);
      assert.equal(
        (await client.observeCreationRetirement(retired)).observation.outcome,
        "not_retired",
      );
      const sealed = await client.retireCreation(retired);
      assert.equal(sealed.retirement.outcome, "retired");
      assert.equal(sealed.runtime.runtimeId, original.runtimeId);
      assert.equal(
        cli("creation-retirement", retired).observation.outcome,
        "retired",
      );
      assert.equal(
        cli("creation-retire", cliKey).retirement.outcome,
        "retired",
      );
      assert.equal(
        (await client.observeCreation(retired)).observation.outcome,
        "not_retained",
      );
      const marker = join(directory, "must-not-exist");
      await assert.rejects(
        client.start(
          {
            ...spec,
            args: ["-c", 'printf effect > "$MARKER"'],
            env: { MARKER: marker },
          },
          retired,
        ),
        (error: unknown) =>
          error instanceof CtxmuxProtocolError &&
          error.code === "creation_retired" &&
          error.creationFailure?.disposition === "not_applied",
      );
      await assert.rejects(readFile(marker), { code: "ENOENT" });
      receipt.checks.forwardFence = {
        sealed,
        cli: cli("creation-retirement", retired),
        markerAbsent: true,
      };
      const lostKey = createOperationKey("lost retirement response");
      const originalWire = createConnection(socketPath);
      await once(originalWire, "connect");
      originalWire.on("error", () => {});
      await new Promise<void>((resolve) => {
        let line = "";
        originalWire.on("data", (part) => {
          line += part.toString();
          if (!line.includes("\n")) return;
          const hello = JSON.parse(line.slice(0, line.indexOf("\n")));
          assert.equal(hello.type, "hello");
          originalWire.pause();
          originalWire.write(
            JSON.stringify({
              type: "request",
              request: { type: "retire_creation", operation_key: lostKey },
            }) + "\n",
          );
          resolve();
        });
        originalWire.write(
          JSON.stringify({
            type: "hello",
            hello: { protocol: original.protocolGeneration },
          }) + "\n",
        );
      });
      await wait(
        async () =>
          (await client.observeCreationRetirement(lostKey)).observation
            .outcome === "retired",
      );
      originalWire.destroy();
      const retries = await Promise.all(
        Array.from({ length: 4 }, () => client.retireCreation(lostKey)),
      );
      for (const retry of retries)
        assert.equal(retry.retirement.outcome, "retired");
      receipt.checks.responseLoss = {
        key: lostKey,
        originalResultUnread: true,
        concurrentRetries: retries.length,
      };
      const run = await client.start(
        spec,
        createOperationKey("retained original"),
      );
      liveRun = run.id;
      await wait(async () =>
        (await replay(run.id)).includes(Buffer.from("ready\n")),
      );
      const retained = cli("creation-retire", "retained original").retirement;
      assert.equal(retained.outcome, "retained");
      assert.equal(retained.run.id, run.id);
      assert.equal(retained.run.pid, run.pid);
      await client.input(run.id, "before-exec\n");
      await wait(async () =>
        (await replay(run.id)).includes(Buffer.from("before-exec\n")),
      );
      const view = await client.attach(run.id),
        daemonPid = daemon!.pid;
      const closed = (async () => {
        try {
          while ((await view.nextEvent()) !== null) {}
          return "eof";
        } catch (error) {
          return String(error);
        }
      })();
      daemon!.kill("SIGHUP");
      await Promise.race([
        closed,
        delay(10_000).then(() => {
          throw Error("exec did not close the original attachment");
        }),
      ]);
      view.close();
      const afterExec = await wait(async () => {
        try {
          return await client.runtimeInfo();
        } catch {
          return false;
        }
      });
      assert.equal(daemon!.pid, daemonPid);
      assert.equal(afterExec.daemonInstanceId, original.daemonInstanceId);
      assert.equal(afterExec.runtimeId, original.runtimeId);
      assert.equal((await client.status(run.id)).pid, run.pid);
      assert.equal(
        (await client.observeCreationRetirement(retired)).observation.outcome,
        "retired",
      );
      await client.input(run.id, "after-exec\n");
      await wait(async () =>
        (await replay(run.id)).includes(Buffer.from("after-exec\n")),
      );
      receipt.checks.healthyExec = {
        daemonPid,
        original,
        afterExec,
        runId: run.id,
        runPid: run.pid,
        originalAttachmentClosed: true,
      };
      await client.stop(await client.prepareStop(run.id));
      liveRun = undefined;
      const beforeCold = await replay(run.id);
      await stopDaemon();
      await startDaemon();
      const afterCold = await client.runtimeInfo();
      assert.equal(afterCold.runtimeId, original.runtimeId);
      assert.notEqual(afterCold.daemonInstanceId, original.daemonInstanceId);
      for (const key of [retired, cliKey])
        assert.equal(
          (await client.observeCreationRetirement(key)).observation.outcome,
          "retired",
        );
      const history = await client.status(run.id);
      assert.equal(history.id, run.id);
      assert.equal(history.state.type, "exited");
      assert.deepEqual(await replay(run.id), beforeCold);
      receipt.checks.cold = {
        afterCold,
        retainedRunId: history.id,
        bytes: beforeCold.length,
        sha256: sha(beforeCold),
      };
      await stopDaemon();
      const settledDatabase = new DatabaseSync(join(state, "state.sqlite3"), {
        readOnly: true,
      });
      const fenceRows = settledDatabase
        .prepare("SELECT count(*) AS count FROM creation_retirements")
        .get();
      assert.equal(fenceRows?.count, 3);
      settledDatabase.close();
      receipt.checks.responseLoss.fenceRows = fenceRows?.count;
      const badState = join(directory, "bad-state"),
        badSocket = join(directory, "bad.sock");
      await cp(state, badState, { recursive: true });
      const badDatabase = new DatabaseSync(join(badState, "state.sqlite3"));
      badDatabase.exec(
        "DROP TABLE creation_retirements; CREATE TABLE creation_retirements(operation_key INTEGER PRIMARY KEY NOT NULL COLLATE BINARY); CREATE UNIQUE INDEX creation_retirements_key ON creation_retirements(operation_key COLLATE BINARY);",
      );
      badDatabase.close();
      const invalid = spawn(
        daemonPath!,
        ["--socket", badSocket, "--state-dir", badState],
        { stdio: ["ignore", "ignore", "pipe"] },
      );
      let invalidError = "";
      invalid.stderr!.on("data", (part) => {
        invalidError += String(part);
      });
      const [invalidCode] = await once(invalid, "exit");
      assert.notEqual(invalidCode, 0);
      await assert.rejects(
        new CtxmuxClient({ socketPath: badSocket }).runtimeInfo(),
      );
      receipt.checks.invalidDomain = {
        exitCode: invalidCode,
        socketUnpublished: true,
        diagnostic: invalidError,
      };
      receipt.status = "passed";
    } finally {
      if (liveRun) {
        try {
          await client.stop(await client.prepareStop(liveRun));
        } catch (error) {
          receipt.cleanupError = String(error);
        }
      }
      await stopDaemon();
      await writeFile(
        join(directory, "receipt.json"),
        JSON.stringify(receipt, null, 2),
      );
      if (process.env.CTXMUX_RETIREMENT_RECEIPT)
        await writeFile(
          process.env.CTXMUX_RETIREMENT_RECEIPT,
          JSON.stringify(receipt, null, 2),
        );
    }
  },
);
