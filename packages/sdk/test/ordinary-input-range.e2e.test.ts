import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import {
  CtxmuxClient,
  defineRun,
  RUNTIME_CAPABILITY_NATIVE_INPUT_RANGE,
} from "../dist/index.js";

const binary = process.env.CTXMUXD_BIN;
if (!binary)
  throw Error("CTXMUXD_BIN must select the rebuilt ordinary Input candidate");
async function wait<T>(read: () => Promise<T | false>): Promise<T> {
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline) {
    const value = await read();
    if (value !== false) return value;
    await delay(10);
  }
  throw Error("private native input observation did not settle");
}

test(
  "ordinary Input SDK consumes exact native ranges across clients and attachment",
  { timeout: 30_000 },
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "ctxmux-input-range-"));
    const socketPath = join(directory, "r.sock");
    const daemon = spawn(binary!, ["--socket", socketPath], {
      stdio: ["ignore", "ignore", "pipe"],
    });
    let errors = "";
    daemon.stderr.on("data", (part) => {
      errors += String(part);
    });
    try {
      const a = new CtxmuxClient({ socketPath }),
        b = new CtxmuxClient({ socketPath });
      const runtime = await wait(async () => {
        if (daemon.exitCode !== null) throw Error(errors);
        try {
          return await a.runtimeInfo();
        } catch {
          return false;
        }
      });
      assert.equal(
        runtime.capabilities[RUNTIME_CAPABILITY_NATIVE_INPUT_RANGE],
        1,
      );
      const run = await a.start(
        defineRun("/bin/sh", {
          args: ["-c", "stty raw -echo; printf READY; exec cat"],
          cwd: directory,
        }),
      );
      async function output() {
        const view = await b.attach(run.id);
        const bytes = Buffer.concat(
          view.snapshot.replay.chunks.map((chunk) => Buffer.from(chunk.data)),
        );
        await view.detach();
        return bytes;
      }
      await wait(async () => (await output()).equals(Buffer.from("READY")));
      const initial = await a.input(run.id, "a");
      assert.deepEqual(initial.receipt.range, { start_byte: 0, end_byte: 1 });
      const [left, right] = await Promise.all([
        a.input(run.id, "bc"),
        b.input(run.id, "界"),
      ]);
      assert.equal(
        left.receipt.range.end_byte - left.receipt.range.start_byte,
        2,
      );
      assert.equal(
        right.receipt.range.end_byte - right.receipt.range.start_byte,
        3,
      );
      const ordered = [left.receipt.range, right.receipt.range].sort(
        (x, y) => x.start_byte - y.start_byte,
      );
      assert.equal(ordered[0]!.start_byte, 1);
      assert.equal(ordered[0]!.end_byte, ordered[1]!.start_byte);
      assert.equal(ordered[1]!.end_byte, 6);
      const view = await a.attach(run.id);
      const attached = await view.input("z");
      assert.deepEqual(attached.receipt.range, { start_byte: 6, end_byte: 7 });
      const empty = { start_byte: 7, end_byte: 7 };
      assert.deepEqual((await view.input("")).receipt.range, empty);
      assert.deepEqual((await b.input(run.id, "")).receipt.range, empty);
      const late = await b.status(run.id);
      assert.equal(late.applied_input_bytes, 7);
      assert.equal(late.pid, run.pid);
      assert.equal(late.state.type, "running");
      assert.equal(initial.receipt.range.end_byte, 1);
      const expected = Buffer.from(
        left.receipt.range.start_byte < right.receipt.range.start_byte
          ? "READYabc界z"
          : "READYa界bcz",
      );
      const originalBytes = await wait(async () => {
        const bytes = await output();
        return bytes.length >= expected.length ? bytes : false;
      });
      assert.deepEqual(
        originalBytes,
        expected,
        "each original payload reached the same live child exactly once",
      );
      await view.detach();
      await a.stop(await a.prepareStop(run.id));
      const sha = (data: Uint8Array) =>
        createHash("sha256").update(data).digest("hex");
      const loaded = Object.fromEntries(
        await Promise.all(
          ["client", "control", "validation"].map(async (name) => [
            name,
            sha(await readFile(new URL(`../dist/${name}.js`, import.meta.url))),
          ]),
        ),
      );
      console.log(
        "ORDINARY_INPUT_NATIVE_RECEIPT",
        JSON.stringify({
          daemon: sha(await readFile(binary!)),
          loaded,
          runtime,
          pid: run.pid,
          initial,
          left,
          right,
          attached,
          empty,
          originalBytes: originalBytes.toString("base64"),
        }),
      );
    } finally {
      if (daemon.exitCode === null) {
        const exited = once(daemon, "exit");
        daemon.kill("SIGINT");
        const [code, signal] = await exited;
        assert.equal(code, 0, errors);
        assert.equal(signal, null);
      }
      await rm(directory, { recursive: true, force: true });
    }
  },
);
