import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createConnection, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import {
  CtxmuxClient,
  RUNTIME_CAPABILITY_NATIVE_INPUT_RECEIPT,
  defineRun,
  inputOperationKey,
  type RecoverableInputOperation,
} from "../dist/index.js";

const binary = process.env.CTXMUXD_BIN;
if (!binary)
  throw new Error(
    "CTXMUXD_BIN must identify the rebuilt Input receipt candidate",
  );

async function until<T>(read: () => Promise<T | undefined>): Promise<T> {
  const deadline = performance.now() + 5000;
  do {
    const observed = await read();
    if (observed !== undefined) return observed;
    await delay(10);
  } while (performance.now() < deadline);
  throw new Error("original PTY condition was not observed");
}

test(
  "a lost ACK is recovered by reading the exact Run and operation without writing again",
  { timeout: 30_000 },
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "ctxmux-input-receipt-"));
    const socketPath = join(directory, "r.sock");
    const proxyPath = join(directory, "p.sock");
    const daemon = spawn(binary, [
      "--socket",
      socketPath,
      "--state-dir",
      join(directory, "state"),
    ]);
    const exit = once(daemon, "exit");
    let stderr = "";
    daemon.stderr.on("data", (data) => {
      stderr += String(data);
    });
    let dropped = 0;
    const proxy = createServer((downstream) => {
      const upstream = createConnection(socketPath);
      downstream.on("error", () => upstream.destroy());
      upstream.on("error", () => downstream.destroy());
      downstream.on("close", () => upstream.destroy());
      downstream.pipe(upstream);
      createInterface({ input: upstream }).on("line", (line) => {
        const frame = JSON.parse(line);
        if (
          frame.type === "response" &&
          frame.response.type === "input_applied"
        ) {
          dropped += 1;
          downstream.destroy();
        } else {
          downstream.write(line + "\n");
        }
      });
    });
    const client = new CtxmuxClient({ socketPath });
    try {
      const runtime = await until(() =>
        client.runtimeInfo().catch(() => undefined),
      );
      assert.equal(
        runtime.capabilities[RUNTIME_CAPABILITY_NATIVE_INPUT_RECEIPT],
        1,
      );
      const start = (witness: string) =>
        client.start(
          defineRun("/usr/bin/python3", {
            args: [
              "-u",
              "-c",
              String.raw`
import os, sys, tty
tty.setraw(0)
with open(sys.argv[1], "wb", buffering=0) as witness:
    os.write(1, b"READY")
    while data := os.read(0, 1):
        witness.write(data)
`,
              join(directory, witness),
            ],
          }),
        );
      const [run, neighbor] = await Promise.all([
        start("original"),
        start("neighbor"),
      ]);
      await Promise.all(
        [run, neighbor].map(({ id }) =>
          until(async () =>
            (await client.status(id)).durable_output_bytes === 5
              ? true
              : undefined,
          ),
        ),
      );
      const received = () => readFile(join(directory, "original"), "latin1");
      const input: RecoverableInputOperation = {
        daemonInstance: runtime.daemonInstanceId,
        runId: run.id,
        operationKey: inputOperationKey(),
        expectedByte: 1,
        cursorPolicy: "exact",
        data: "U",
      };
      assert.deepEqual(await client.observeInputReceipt(input), {
        state: "absent",
      });
      await client.input(run.id, "Q");
      await until(async () => ((await received()) === "Q" ? true : undefined));
      assert.deepEqual(await client.observeInputReceipt(input), {
        state: "absent",
      });

      proxy.listen(proxyPath);
      await once(proxy, "listening");
      const writer = new CtxmuxClient({ socketPath: proxyPath });
      await assert.rejects(writer.recoverableInput(input));
      assert.equal(dropped, 1);
      await until(async () => ((await received()) === "QU" ? true : undefined));
      const receipt = {
        state: "applied",
        range: { start_byte: 1, end_byte: 2 },
      };
      assert.deepEqual(await client.observeInputReceipt(input), receipt);
      assert.deepEqual(await client.observeInputReceipt(input), receipt);
      assert.deepEqual(
        await client.observeInputReceipt({
          ...input,
          operationKey: inputOperationKey(),
          expectedByte: 2,
        }),
        { state: "absent" },
      );
      assert.deepEqual(
        await client.observeInputReceipt({
          ...input,
          operationKey: inputOperationKey(),
        }),
        { state: "unavailable" },
      );
      assert.deepEqual(
        await client.observeInputReceipt({ ...input, runId: neighbor.id }),
        { state: "absent" },
      );
      await assert.rejects(
        client.observeInputReceipt({ ...input, daemonInstance: randomUUID() }),
        { code: "daemon_instance_mismatch" },
      );
      await assert.rejects(
        client.observeInputReceipt({ ...input, expectedByte: 0 }),
        { code: "input_operation_conflict" },
      );
      await assert.rejects(
        client.observeInputReceipt({ ...input, runId: randomUUID() }),
        { code: "run_not_found" },
      );

      assert.deepEqual((await client.input(run.id, "Z")).receipt.range, {
        start_byte: 2,
        end_byte: 3,
      });
      await until(async () =>
        (await received()).endsWith("Z") ? true : undefined,
      );
      assert.equal(await received(), "QUZ");
      assert.equal((await client.status(run.id)).pid, run.pid);
      assert.equal((await client.status(run.id)).attachments, 0);
      assert.equal(await readFile(join(directory, "neighbor"), "latin1"), "");
      await Promise.all(
        [run, neighbor].map(async ({ id }) =>
          client.stop(await client.prepareStop(id)),
        ),
      );
      assert.deepEqual(await client.observeInputReceipt(input), receipt);
    } catch (error) {
      console.error(stderr);
      throw error;
    } finally {
      proxy.close();
      daemon.kill("SIGINT");
      await exit;
      await rm(directory, { recursive: true, force: true });
    }
  },
);
