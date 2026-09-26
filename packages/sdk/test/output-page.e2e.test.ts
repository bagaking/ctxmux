import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, createConnection } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import {
  activateRuntime,
  CtxmuxClient,
  defineRun,
  RUNTIME_CAPABILITY_OUTPUT_PAGE,
  type TerminalReadPosition,
} from "@ctxmux/sdk";

const executable = process.env.CTXMUXD_BIN;
assert.ok(executable, "select the built daemon");

// Count the actual NDJSON responses, including the hello, before SDK decoding.
// Only the measured reader uses this socket. No PTY output is written to disk.
function capture(destination: string) {
  const stats = { wire: 0, base64: 0, decoded: 0, seed: 0, attached: 0 };
  const server = createServer((reader) => {
    const owner = createConnection(destination);
    reader.on("error", () => owner.destroy());
    owner.on("error", () => reader.destroy());
    reader.on("close", () => owner.destroy());
    owner.on("data", (bytes: Buffer) => {
      stats.wire += bytes.length;
    });
    createInterface({ input: owner }).on("line", (line) => {
      const frame = JSON.parse(line) as {
        type: string;
        data?: string;
        response?: { page?: { chunk?: { data: string } } };
        event?: { chunk?: { data: string } };
      };
      if (frame.type === "attached") stats.attached++;
      if (frame.type === "terminal_checkpoint_chunk" && frame.data)
        stats.seed += Buffer.byteLength(frame.data, "base64");
      const data =
        frame.response?.page?.chunk?.data ?? frame.event?.chunk?.data;
      if (data) {
        stats.base64 += data.length;
        stats.decoded += Buffer.byteLength(data, "base64");
      }
    });
    reader.pipe(owner).pipe(reader);
  });
  return {
    server,
    take() {
      const snapshot = { ...stats };
      for (const key of Object.keys(stats) as (keyof typeof stats)[])
        stats[key] = 0;
      return snapshot;
    },
  };
}

const child = `
  process.stdout.write("0123456789");
  require("node:readline").createInterface({input:process.stdin,terminal:false})
    .on("line", line=>process.stdout.write(Buffer.alloc(Number(line),"x")));
`;

test(
  "original PTY range and retained screen bound source delivery independently of history",
  { timeout: 30000 },
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "cm-page-"));
    const socketPath = join(directory, "r");
    const meter = capture(socketPath);
    const proxy = join(directory, "p");
    const runtime = await activateRuntime({
      executable,
      socketPath,
      resourceLimits: { run_output_bytes: 2 * 1024 * 1024 },
      requiredCapabilities: { [RUNTIME_CAPABILITY_OUTPUT_PAGE]: 1 },
    });
    const control = new CtxmuxClient({
      socketPath,
      expectedRuntimeIdentity: runtime.runtime,
    });
    const reader = new CtxmuxClient({
      socketPath: proxy,
      expectedRuntimeIdentity: runtime.runtime,
    });
    try {
      meter.server.listen(proxy);
      await once(meter.server, "listening");
      const run = await control.start(
        defineRun("sh", {
          args: [
            "-c",
            'stty -echo -opost; exec "$@"',
            "output-page",
            process.execPath,
            "-e",
            child,
          ],
        }),
      );
      const id = run.id;
      let head = 10;
      async function append(count: number) {
        if (count > 0) await control.input(id, String(count) + "\n");
        head += count;
        for (let i = 0; i < 300; i++) {
          const info = await control.status(id);
          if (info.latest_output_bytes >= head) {
            assert.equal(info.latest_output_bytes, head);
            assert.equal(info.pid, run.pid);
            return;
          }
          await delay(5);
        }
        assert.fail("original Run failed to drain output");
      }
      async function hot(start: TerminalReadPosition) {
        let position = start;
        const initialBacklog = head - start.through_byte;
        const begin = performance.now();
        do {
          const page = await reader.readTerminalDelta(id, position);
          assert.ok(page.terminal);
          assert.equal(page.through_byte, head);
          const bytes = page.chunk?.data ?? new Uint8Array();
          assert.ok(bytes.every((value) => value === 120));
          assert.equal(
            page.terminal.next_position.through_byte,
            position.through_byte + bytes.length,
          );
          position = page.terminal.next_position;
        } while (position.through_byte < head);
        const elapsed = performance.now() - begin;
        const stats = meter.take();
        assert.equal(stats.attached, 0);
        assert.equal(stats.seed, 0);
        assert.equal(stats.decoded, initialBacklog);
        return {
          position,
          stats,
          elapsed,
          initialBacklog,
          remaining: head - position.through_byte,
        };
      }
      try {
        await append(0);
        const seed = (await control.readTerminal(id)).position;
        assert.ok(seed);
        assert.equal(seed.through_byte, 10);
        await append(5);
        const middle = (await hot(seed)).position;
        await append(5);
        const fromMiddle = await hot(middle);
        assert.equal(fromMiddle.stats.decoded, 5);
        const cold = await control.attachTerminalRead(id, middle);
        try {
          const terminal = cold.snapshot.terminal;
          assert.equal(terminal.type, "basic_vt");
          assert.equal(terminal.checkpoint.through_byte, 10);
          assert.deepEqual(terminal.checkpoint.read_position, middle);
          assert.equal(cold.snapshot.replay.chunks[0]?.start_byte, 10);
          assert.equal(
            Buffer.concat(
              cold.snapshot.replay.chunks.map((c) => c.data),
            ).toString(),
            "xxxxxxxxxx",
          );
        } finally {
          await cold.detach();
        }
        let position = fromMiddle.position;
        for (const suffix of [0, 8192, 900000]) {
          await append(20 + suffix - head);
          const raw = await reader.readOutputRange(id, 16, 20);
          assert.equal(raw.latest_output_bytes, head);
          assert.equal(Buffer.from(raw.chunk!.data).toString(), "xxxx");
          const measured = meter.take();
          assert.equal(measured.attached, 0);
          assert.equal(measured.decoded, 4);
          assert.equal(measured.base64, 8);
          const legacy = await reader.attach(id, 16);
          const old = meter.take();
          assert.equal(old.decoded, 4 + suffix);
          await legacy.detach();
          meter.take();
          console.log(JSON.stringify({ suffix, range: measured, legacy: old }));
          position = (await hot(position)).position;
          // Same delta, increasing distance from the retained seed.
          await append(2048);
          const next = await hot(position);
          const before = await reader.readTerminal(id, position);
          const oldHot = meter.take();
          assert.equal(oldHot.decoded, head - 10);
          assert.ok(oldHot.seed > 0);
          assert.deepEqual(before.position, next.position);
          assert.equal(
            before.snapshot.replay.chunks.reduce(
              (n, c) => n + c.data.length,
              0,
            ),
            2048,
          );
          console.log(
            JSON.stringify({
              history: position.through_byte - 10,
              delta: next.stats,
              legacy: oldHot,
              initialBacklog: next.initialBacklog,
              remaining: next.remaining,
              catchupMs: next.elapsed,
            }),
          );
          position = next.position;
        }
        const slow = position;
        let delivered = 0;
        for (let i = 0; i < 32; i++) {
          await append(2048);
          const read = await hot(position);
          delivered += read.stats.decoded;
          position = read.position;
        }
        assert.equal(delivered, 65536);
        const catchup = await hot(slow);
        assert.deepEqual(catchup.position, position);
        let emptyWire = 0;
        for (let i = 0; i < 3; i++) {
          const empty = await hot(position);
          assert.deepEqual(empty.position, position);
          emptyWire += empty.stats.wire;
        }
        console.log(
          JSON.stringify({
            delivered,
            slow: catchup.stats,
            initialBacklog: catchup.initialBacklog,
            remaining: catchup.remaining,
            catchupMs: catchup.elapsed,
            emptyWire,
          }),
        );
        const end = head;
        await append(5);
        let cursor = end - 65537;
        while (cursor < end) {
          const range = await reader.readOutputRange(id, cursor, end);
          assert.equal(range.through_byte, end);
          assert.ok(range.chunk);
          cursor = range.chunk.end_byte;
        }
        assert.equal(meter.take().decoded, 65537);
        assert.equal((await control.status(id)).attachments, 0);
      } finally {
        await control.stop(await control.prepareStop(id));
      }
    } finally {
      meter.server.close();
      await runtime.shutdown();
      await rm(directory, { recursive: true, force: true });
    }
  },
);

const pageWriter = `
  process.stdout.write("x".repeat(65556));
  const lines = require("node:readline").createInterface({ input: process.stdin, terminal: false });
  lines.on("line", line => {
    if (line === "first") process.stdout.write("a".repeat(65536) + "!");
    if (line === "second") process.stdout.write("b".repeat(2048));
  });
`;

// One byte remains at the first sampled head. Give the writer a turn before
// requesting a second page, with a resize at precisely that old head.
for (const [mode, persistent, hotWindow] of [
  ["persistent default", true, false],
  ["persistent bounded", true, true],
  ["memory bounded", false, true],
] as const) {
  test(
    `a hot page resamples output and equal-byte geometry (${mode})`,
    { timeout: 15000 },
    async () => {
      const directory = await mkdtemp(join(tmpdir(), "cm-delta-"));
      const socketPath = join(directory, "r");
      const runtime = await activateRuntime({
        executable,
        socketPath,
        ...(persistent ? { stateDir: join(directory, "state") } : {}),
        ...(hotWindow
          ? { resourceLimits: { run_output_bytes: 256 * 1024 } }
          : {}),
        requiredCapabilities: { [RUNTIME_CAPABILITY_OUTPUT_PAGE]: 1 },
      });
      const client = new CtxmuxClient({
        socketPath,
        expectedRuntimeIdentity: runtime.runtime,
      });
      try {
        const run = await client.start(
          defineRun("sh", {
            args: [
              "-c",
              'stty -echo -opost; exec "$@"',
              "page-writer",
              process.execPath,
              "-e",
              pageWriter,
            ],
          }),
        );
        const id = run.id;
        async function waitForHead(expected: number) {
          for (let i = 0; i < 300; i++) {
            const info = await client.status(id);
            assert.equal(info.pid, run.pid);
            if (info.latest_output_bytes === expected && info.attachments === 0)
              return;
            await delay(5);
          }
          assert.fail(
            `expected original Run at byte ${String(expected)} with no views`,
          );
        }
        try {
          await waitForHead(65556);
          const start = (await client.readTerminal(id)).position;
          assert.ok(start);
          assert.equal(start.through_byte, 65556);
          await client.input(id, "first\n");
          await waitForHead(131093);
          const first = await client.readTerminalDelta(id, start);
          assert.ok(first.terminal && first.chunk);
          assert.equal(first.through_byte, 131093);
          assert.equal(first.chunk.start_byte, 65556);
          assert.equal(first.chunk.end_byte, 131092);
          assert.ok(
            Buffer.from(first.chunk.data).equals(Buffer.alloc(65536, "a")),
          );
          assert.deepEqual(first.terminal.resizes, []);
          const next = first.terminal.next_position;
          assert.deepEqual(next, { ...start, through_byte: 131092 });
          const size = { rows: 29, cols: 73 };
          await client.resize(id, size);
          await client.input(id, "second\n");
          await waitForHead(133141);
          const second = await client.readTerminalDelta(id, next);
          assert.ok(second.terminal && second.chunk);
          assert.equal(second.through_byte, 133141);
          assert.equal(second.chunk.start_byte, 131092);
          assert.equal(second.chunk.end_byte, 133141);
          assert.equal(
            Buffer.from(second.chunk.data).toString(),
            "!" + "b".repeat(2048),
          );
          assert.deepEqual(second.terminal.resizes, [
            {
              size,
              through_byte: first.through_byte,
              resize_revision: start.resize_revision + 1,
            },
          ]);
          const applied = second.terminal.next_position;
          assert.deepEqual(applied, {
            ...start,
            through_byte: 133141,
            resize_revision: start.resize_revision + 1,
          });
          const equalHead = { rows: 31, cols: 77 };
          await client.resize(id, equalHead);
          const last = await client.readTerminalDelta(id, applied);
          assert.equal(last.chunk, null);
          assert.deepEqual(last.terminal?.resizes, [
            {
              size: equalHead,
              through_byte: applied.through_byte,
              resize_revision: applied.resize_revision + 1,
            },
          ]);
          assert.deepEqual(last.terminal?.next_position, {
            ...applied,
            resize_revision: applied.resize_revision + 1,
          });
          assert.equal((await client.status(id)).attachments, 0);
        } finally {
          await client.stop(await client.prepareStop(id));
        }
      } finally {
        await runtime.shutdown();
        await rm(directory, { recursive: true, force: true });
      }
    },
  );
}
