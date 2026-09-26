import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import {
  activateRuntime,
  CtxmuxClient,
  CtxmuxProtocolError,
  defineRun,
  RUNTIME_CAPABILITY_NATIVE_TERMINAL_READ_POSITION,
  type Attachment,
  type RunId,
} from "@ctxmux/sdk";

const daemon = process.env.CTXMUXD_BIN;
const cli = process.env.CTXMUX_BIN;
assert.ok(daemon && cli, "select the daemon and CLI built from this source");

const oldCut = 11224;
const replayTail = Buffer.concat([
  Buffer.from("\x1b[6n"),
  Buffer.alloc(22, "b"),
]);
const hotBytes = 16 * 1024;
const child = `
  const readline = require("node:readline");
  process.stdout.write(Buffer.alloc(${String(oldCut)}, "a"));
  readline.createInterface({ input: process.stdin, terminal: false }).on("line", line => {
    if (line === "tail") process.stdout.write(Buffer.from("${replayTail.toString("hex")}", "hex"));
    else if (line === "evict") process.stdout.write(Buffer.alloc(${String(hotBytes + 1)}, "c"));
    else process.stdout.write(line + "\\n");
  });
`;

async function atHead(client: CtxmuxClient, id: RunId, head: number) {
  for (let attempt = 0; attempt < 100; attempt++) {
    const info = await client.status(id);
    if (info.latest_output_bytes >= head) {
      assert.equal(info.latest_output_bytes, head);
      return info;
    }
    await delay(20);
  }
  assert.fail(`Run did not reach output byte ${String(head)}`);
}

function terminal(view: Attachment) {
  const terminal = view.snapshot.terminal;
  assert.equal(terminal.type, "basic_vt");
  return terminal;
}

async function expectTail(
  view: Attachment,
  start: number,
  expected: Buffer,
): Promise<void> {
  let cursor = start;
  const chunks: Buffer[] = [];
  for (const chunk of view.snapshot.replay.chunks) {
    assert.equal(chunk.start_byte, cursor);
    cursor = chunk.end_byte;
    chunks.push(Buffer.from(chunk.data));
  }
  assert.equal(cursor, view.snapshot.replay.latest_output_bytes);
  chunks.push(await readLive(view, cursor, start + expected.length));
  assert.deepEqual(Buffer.concat(chunks), expected);
}

async function readLive(
  view: Attachment,
  cursor: number,
  through: number,
): Promise<Buffer> {
  const chunks: Buffer[] = [];
  while (cursor < through) {
    const event = await view.nextEvent();
    assert.ok(event);
    if (event.type === "service_changed") {
      assert.equal(event.service.owner.type, "serving");
      continue;
    }
    assert.equal(event.type, "output");
    assert.equal(event.chunk.start_byte, cursor);
    cursor = event.chunk.end_byte;
    chunks.push(Buffer.from(event.chunk.data));
  }
  assert.equal(cursor, through);
  return Buffer.concat(chunks);
}

const readUnavailable = (error: unknown) =>
  error instanceof CtxmuxProtocolError &&
  error.code === "terminal_read_unavailable";

test(
  "real PTY restores the original terminal cut and survives expiry",
  { timeout: 20000 },
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "ctxmux-terminal-read-"));
    const socketPath = join(directory, "r.sock");
    const runtime = await activateRuntime({
      executable: daemon,
      socketPath,
      resourceLimits: { run_output_bytes: hotBytes },
      requiredCapabilities: {
        [RUNTIME_CAPABILITY_NATIVE_TERMINAL_READ_POSITION]: 1,
      },
    });
    const client = new CtxmuxClient({
      socketPath,
      expectedRuntimeIdentity: runtime.runtime,
    });
    const views: Attachment[] = [];
    const runs: RunId[] = [];
    try {
      assert.match(
        execFileSync(cli, ["--version"], { encoding: "utf8" }),
        /ctxmux/,
      );
      const spec = defineRun("/bin/sh", {
        args: [
          "-c",
          'stty -echo -opost; exec "$@"',
          "terminal-read",
          process.execPath,
          "-e",
          child,
        ],
      });
      const original = await client.start(spec);
      const neighbor = await client.start(spec);
      runs.push(original.id, neighbor.id);
      assert.notEqual(original.pid, neighbor.pid);
      for (const run of [original, neighbor])
        await atHead(client, run.id, oldCut);

      const first = await client.attachTerminalRead(original.id);
      views.push(first);
      const seed = terminal(first).checkpoint;
      const saved = seed.read_position;
      assert.ok(saved);
      assert.equal(saved.through_byte, oldCut);
      assert.equal(seed.through_byte, oldCut);
      const seedBytes = first.snapshot.terminal_restore;
      await first.detach();
      const geometry = [
        { rows: 27, cols: 75 },
        { rows: 29, cols: 73 },
      ];
      for (const size of geometry) {
        const { receipt } = await client.resize(original.id, size);
        assert.deepEqual(receipt.applied_size, size);
      }
      assert.equal(
        (await atHead(client, original.id, oldCut)).applied_input_bytes,
        0,
      );

      const geometryOnly = await client.readTerminalDelta(original.id, saved);
      assert.equal(geometryOnly.chunk, null);
      assert.deepEqual(
        geometryOnly.terminal?.resizes.map((r) => r.size),
        geometry,
      );
      assert.equal(
        geometryOnly.terminal?.next_position.resize_revision,
        saved.resize_revision + 2,
      );
      assert.equal((await client.status(original.id)).attachments, 0);

      for (const run of [original, neighbor]) {
        await client.input(run.id, "tail\n");
        await atHead(client, run.id, oldCut + replayTail.length);
      }
      const legacy = await client.attachTerminal(neighbor.id, oldCut);
      views.push(legacy);
      assert.equal(terminal(legacy).checkpoint.through_byte, 11250);
      assert.equal(legacy.snapshot.replay.chunks.length, 0);

      const reopened = new CtxmuxClient({
        socketPath,
        expectedRuntimeIdentity: runtime.runtime,
      });
      const exact = await reopened.attachTerminalRead(original.id, saved);
      views.push(exact);
      assert.deepEqual(terminal(exact).checkpoint, seed);
      assert.deepEqual(exact.snapshot.terminal_restore, seedBytes);
      assert.deepEqual(
        terminal(exact).resizes,
        geometry.map((size, i) => ({
          size,
          through_byte: oldCut,
          resize_revision: saved.resize_revision + i + 1,
        })),
      );
      await expectTail(exact, oldCut, replayTail);
      const polled = await reopened.readTerminal(original.id, saved);
      assert.deepEqual(
        Buffer.concat(
          polled.snapshot.replay.chunks.map((chunk) => Buffer.from(chunk.data)),
        ),
        replayTail,
      );
      assert.equal(polled.position?.through_byte, oldCut + replayTail.length);
      assert.ok(polled.position);
      const advanced = await reopened.attachTerminalRead(
        original.id,
        polled.position,
      );
      views.push(advanced);
      await expectTail(advanced, oldCut, replayTail);
      const empty = await reopened.readTerminal(original.id, polled.position);
      assert.deepEqual(empty.snapshot.replay.chunks, []);
      assert.deepEqual(empty.position, polled.position);
      const between = { ...saved, resize_revision: saved.resize_revision + 1 };
      const after = { ...saved, resize_revision: saved.resize_revision + 2 };
      const delta = await reopened.readTerminalDelta(original.id, between);
      assert.deepEqual(
        delta.terminal?.resizes,
        terminal(exact).resizes.slice(1),
      );
      assert.deepEqual(delta.terminal?.next_position, polled.position);
      assert.deepEqual(Buffer.from(delta.chunk!.data), replayTail);
      const noChange = await reopened.readTerminalDelta(
        original.id,
        polled.position,
      );
      assert.equal(noChange.chunk, null);
      assert.deepEqual(noChange.terminal?.resizes, []);
      assert.deepEqual(noChange.terminal?.next_position, polled.position);
      await assert.rejects(
        reopened.readTerminalDelta(neighbor.id, saved),
        readUnavailable,
      );
      await assert.rejects(
        reopened.readTerminalDelta(original.id, {
          ...between,
          through_byte: oldCut + 1,
        }),
        readUnavailable,
      );
      for (const position of [between, after]) {
        const view = await reopened.attachTerminalRead(original.id, position);
        views.push(view);
        assert.deepEqual(terminal(view).checkpoint.read_position, position);
        assert.deepEqual(view.snapshot.terminal_restore, seedBytes);
        await view.detach();
      }
      await assert.rejects(
        reopened.attachTerminalRead(original.id, {
          ...between,
          through_byte: oldCut + 1,
        }),
        readUnavailable,
      );
      await assert.rejects(
        reopened.attachTerminalRead(original.id, {
          ...saved,
          seed_id: randomUUID(),
        }),
        readUnavailable,
      );
      await assert.rejects(
        reopened.attachTerminalRead(neighbor.id, saved),
        readUnavailable,
      );
      assert.equal((await client.status(original.id)).applied_input_bytes, 5);

      const live = Buffer.from("live-after-join\n");
      const [joined, write] = await Promise.all([
        reopened.attachTerminalRead(original.id, between),
        client.input(original.id, live),
      ]);
      views.push(joined);
      assert.deepEqual(write.receipt.range, {
        start_byte: 5,
        end_byte: 5 + live.length,
      });
      await expectTail(joined, oldCut, Buffer.concat([replayTail, live]));
      const afterJoin = Buffer.from("after-join\n");
      await client.input(original.id, afterJoin);
      const liveHead = oldCut + replayTail.length + live.length;
      assert.deepEqual(
        await readLive(joined, liveHead, liveHead + afterJoin.length),
        afterJoin,
      );
      const mutable = { ...polled.position };
      const pending = reopened.readTerminal(original.id, mutable);
      mutable.through_byte = liveHead + afterJoin.length;
      const increment = await pending;
      assert.equal(
        increment.snapshot.replay.chunks[0]?.start_byte,
        polled.position.through_byte,
      );
      assert.deepEqual(
        Buffer.concat(
          increment.snapshot.replay.chunks.map((chunk) =>
            Buffer.from(chunk.data),
          ),
        ),
        Buffer.concat([live, afterJoin]),
      );
      assert.equal(increment.position?.through_byte, mutable.through_byte);

      await client.input(original.id, "evict\n");
      const newHead = liveHead + afterJoin.length + hotBytes + 1;
      const evicted = await atHead(client, original.id, newHead);
      assert.ok(evicted.first_available_byte > oldCut);
      await assert.rejects(
        reopened.attachTerminalRead(original.id, saved),
        readUnavailable,
      );
      await assert.rejects(
        reopened.readTerminalDelta(original.id, saved),
        readUnavailable,
      );
      for (let attempt = 0; attempt < 2; attempt++) {
        const gap = await reopened.readOutputRange(original.id, 0, 4);
        assert.equal(gap.first_available_byte, evicted.first_available_byte);
        assert.equal(gap.latest_output_bytes, newHead);
        assert.equal(gap.truncated, true);
        assert.equal(gap.chunk, null);
      }
      const renewed = await reopened.attachTerminalRead(original.id);
      views.push(renewed);
      assert.notEqual(
        terminal(renewed).checkpoint.read_position?.seed_id,
        saved.seed_id,
      );

      for (const [run, head, input] of [
        [original, newHead, 5 + live.length + afterJoin.length + 6],
        [neighbor, oldCut + replayTail.length, 5],
      ] as const) {
        const view = await client.attach(run.id, head);
        views.push(view);
        const probe = Buffer.from("healthy\n");
        const { receipt } = await client.input(run.id, probe);
        assert.deepEqual(receipt.range, {
          start_byte: input,
          end_byte: input + probe.length,
        });
        await expectTail(view, head, probe);
        const info = await client.status(run.id);
        assert.equal(info.pid, run.pid);
        assert.equal(info.state.type, "running");
        assert.equal(info.native_service?.owner.type, "serving");
      }
      console.log(
        `verified original byte ${String(oldCut)} at three resize revisions; legacy ${String(oldCut + replayTail.length)}; replay/live exact; expired position; two original healthy PTYs`,
      );
    } finally {
      try {
        await Promise.all(views.map((view) => view.detach().catch(() => {})));
        for (const id of runs) await client.stop(await client.prepareStop(id));
      } finally {
        await runtime.shutdown();
        await rm(directory, { recursive: true, force: true });
      }
    }
  },
);
