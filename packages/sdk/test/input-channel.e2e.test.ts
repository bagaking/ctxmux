import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createConnection, createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import {
  CtxmuxClient,
  CtxmuxAttachmentObservationUnavailableError,
  defineRun,
  type Attachment,
  type InputChannel,
} from "../dist/index.js";

const binary = process.env.CTXMUXD_BIN;
if (!binary)
  throw Error("CTXMUXD_BIN must identify the rebuilt input-channel candidate");
async function observe<T>(
  read: () => Promise<T>,
  ready: (value: T) => boolean,
  milliseconds = 2000,
): Promise<T> {
  const deadline = Date.now() + milliseconds;
  let value = await read();
  while (!ready(value) && Date.now() < deadline) {
    await delay(5);
    value = await read();
  }
  return value;
}

test(
  "input channel admits 134 ordered native reports through a bounded window while first ACK is delayed",
  { timeout: 30_000 },
  async () => {
    const sha = (data: Uint8Array) =>
      createHash("sha256").update(data).digest("hex");
    const artifact = {
      daemon: sha(await readFile(binary!)),
      loaded: Object.fromEntries(
        await Promise.all(
          ["client", "pending-commands", "input-channel", "wire"].map(
            async (name) => [
              name,
              sha(
                await readFile(new URL(`../dist/${name}.js`, import.meta.url)),
              ),
            ],
          ),
        ),
      ),
    };
    console.log("INPUT_CHANNEL_LOADED", JSON.stringify(artifact));
    const directory = await mkdtemp(join(tmpdir(), "ctxmux-input-channel-"));
    const socketPath = join(directory, "r.sock"),
      proxyPath = join(directory, "p.sock");
    const daemon = spawn(binary!, ["--socket", socketPath], {
      stdio: ["ignore", "ignore", "pipe"],
    });
    let stderr = "";
    daemon.stderr.on("data", (part) => {
      stderr += String(part);
    });
    const sockets = new Set<Socket>();
    const held: string[] = [];
    let downstream: Socket | undefined,
      automatic = false,
      received = 0,
      acknowledged = 0,
      peak = 0;
    const firstAck = Promise.withResolvers<void>();
    const server = createServer((socket) => {
      downstream = socket;
      sockets.add(socket);
      const upstream = createConnection(socketPath);
      sockets.add(upstream);
      socket.on("error", () => {});
      upstream.on("error", () => {});
      socket.pipe(upstream);
      let lines = "";
      upstream.on("data", (part) => {
        lines += String(part);
        while (lines.includes("\n")) {
          const end = lines.indexOf("\n"),
            line = lines.slice(0, end + 1);
          lines = lines.slice(end + 1);
          const frame = JSON.parse(line);
          if (frame.type === "command_result") {
            received += 1;
            peak = Math.max(peak, received - acknowledged);
            if (automatic) {
              socket.write(line);
              acknowledged += 1;
            } else held.push(line);
            firstAck.resolve();
          } else socket.write(line);
        }
      });
      upstream.on("end", () => socket.end());
      socket.on("close", () => upstream.destroy());
    });
    let channel: InputChannel | undefined;
    const views: Attachment[] = [];
    try {
      const client = new CtxmuxClient({ socketPath });
      const ready = await observe(
        async () => {
          try {
            return await client.runtimeInfo();
          } catch {
            return undefined;
          }
        },
        (value) => value !== undefined,
        10_000,
      );
      assert.ok(ready, stderr);
      assert.equal(ready.capabilities["native.input_channel"], 1);
      const run = await client.start(
        defineRun("/bin/sh", {
          args: ["-c", "stty raw -echo; printf READY; exec cat"],
          cwd: directory,
        }),
      );
      const read = async () => {
        const view = await client.attach(run.id);
        const bytes = Buffer.concat(
          view.snapshot.replay.chunks.map((chunk) => Buffer.from(chunk.data)),
        );
        await view.detach();
        return bytes;
      };
      assert.equal(
        (
          await observe(read, (value) => value.toString() === "READY")
        ).toString(),
        "READY",
      );
      server.listen(proxyPath);
      await once(server, "listening");
      channel = await new CtxmuxClient({
        socketPath: proxyPath,
        expectedRuntimeIdentity: ready,
      }).openInput(run.id);
      assert.equal(channel.snapshot.id, run.id);
      assert.equal(channel.snapshot.attachments, 0);
      assert.equal(channel.runtime.daemonInstanceId, ready.daemonInstanceId);
      const detached = await client.attach(run.id);
      views.push(detached);
      await detached.detach();
      const failedView = await new CtxmuxClient({
        socketPath,
        attachmentViewResources: { payloadBytes: 0, envelopeBytes: 0 },
      }).attach(run.id);
      views.push(failedView);
      const reports = Array.from(
        { length: 134 },
        (_, index) => new Uint8Array([65 + (index % 26)]),
      );
      const completions: ReturnType<InputChannel["input"]>[] = [];
      let sent = 0,
        firstSettled = false;
      const dispatch = (async () => {
        for (const report of reports) {
          await channel!.waitWritable(report.byteLength);
          const result = channel!.input(report); // synchronous wire admission
          void result.catch(() => {});
          completions.push(result);
          sent += 1;
          if (sent === 1)
            void result.then(
              () => {
                firstSettled = true;
              },
              () => {},
            );
        }
      })();
      void dispatch.catch(() => {});
      await firstAck.promise;
      const beforeAck = await observe(
        () => client.status(run.id),
        (value) => value.applied_input_bytes === 64,
      );
      assert.equal(
        beforeAck.applied_input_bytes,
        64,
        "second and later native admissions must precede first ACK delivery",
      );
      assert.ok(
        (await failedView.nextEvent().catch((error) => error)) instanceof
          CtxmuxAttachmentObservationUnavailableError,
        "output view failure cannot revoke independent input",
      );
      failedView.close();
      assert.equal(firstSettled, false);
      assert.equal(sent, 64);
      assert.ok(held.length > 0);
      downstream!.write(held.shift()!);
      acknowledged += 1;
      const afterOne = await observe(
        () => client.status(run.id),
        (value) => value.applied_input_bytes === 65,
      );
      assert.equal(
        afterOne.applied_input_bytes,
        65,
        "one released slot admits exactly the next report",
      );
      assert.equal(sent, 65);
      automatic = true;
      for (const line of held.splice(0)) {
        downstream!.write(line);
        acknowledged += 1;
      }
      await dispatch;
      const accepted = await Promise.all(completions);
      assert.equal(accepted.length, 134);
      assert.ok(peak <= 64);
      accepted.forEach((item, index) =>
        assert.deepEqual(item.receipt.range, {
          start_byte: index,
          end_byte: index + 1,
        }),
      );
      const expected = Buffer.concat([Buffer.from("READY"), ...reports]);
      assert.deepEqual(
        await observe(read, (value) => value.length >= expected.length),
        expected,
      );
      const second = await client.openInput(run.id);
      assert.deepEqual((await second.input("!")).receipt.range, {
        start_byte: 134,
        end_byte: 135,
      });
      second.close();
      await second.closed;
      assert.equal(
        (await client.status(run.id)).state.type,
        "running",
        "control close leaves original Run live",
      );
      await client.stop(await client.prepareStop(run.id));
      assert.equal(
        await Promise.race([
          channel.closed.then(() => true),
          delay(2000).then(() => false),
        ]),
        true,
        "terminal publication retires the original input wire",
      );
      // A fresh Run has no output reader at all; its original waiter retires it.
      const cold = await client.start(
        defineRun("/bin/sh", { args: ["-c", "read line"], cwd: directory }),
      );
      const coldInput = await client.openInput(cold.id);
      await coldInput.input("done\n");
      assert.equal(
        await Promise.race([
          coldInput.closed.then(() => true),
          delay(2000).then(() => false),
        ]),
        true,
        "cold channel closes without output/status/input polling",
      );
      console.log(
        "INPUT_CHANNEL_NATIVE_RECEIPT",
        JSON.stringify({
          ...artifact,
          beforeAck: beforeAck.applied_input_bytes,
          afterOne: afterOne.applied_input_bytes,
          sent,
          received,
          peak,
          first: accepted[0],
          last: accepted.at(-1),
          coldClosed: true,
        }),
      );
    } finally {
      channel?.close();
      for (const view of views) view.close();
      for (const socket of sockets) socket.destroy();
      if (server.listening) {
        const closed = once(server, "close");
        server.close();
        await closed;
      }
      if (daemon.exitCode === null) {
        const exited = once(daemon, "exit");
        daemon.kill("SIGINT");
        const [code] = await exited;
        assert.equal(code, 0, stderr);
      }
      await rm(directory, { recursive: true, force: true });
    }
  },
);
