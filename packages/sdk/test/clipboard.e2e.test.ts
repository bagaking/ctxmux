import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import {
  CtxmuxClient,
  CtxmuxProtocolError,
  NATIVE_CLIPBOARD_VERSION,
  RUNTIME_CAPABILITY_NATIVE_CLIPBOARD,
  clipboardKey,
  createOperationKey,
  defineRun,
  type ClipboardChannel,
  type ClipboardRange,
} from "../dist/index.js";

const binary = process.env.CTXMUXD_BIN;
if (binary === undefined)
  throw new Error("CTXMUXD_BIN must select the rebuilt clipboard candidate");

async function until<T>(read: () => Promise<T | undefined>): Promise<T> {
  const deadline = performance.now() + 5000;
  do {
    const observed = await read();
    if (observed !== undefined) return observed;
    await delay(10);
  } while (performance.now() < deadline);
  throw new Error("original clipboard condition was not observed");
}

const command = (value: string) => `\x1b]52;c;${value}\x07`;
const hasCode = (code: string) => (error: unknown) =>
  error instanceof CtxmuxProtocolError && error.code === code;

test(
  "hidden Native PTY owns color replies, read positions and one live clipboard lane",
  { timeout: 30000 },
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "ctxmux-clip-"));
    const socketPath = join(directory, "r.sock");
    const daemon = spawn(
      binary,
      ["--socket", socketPath, "--state-dir", join(directory, "state")],
      {
        stdio: ["ignore", "ignore", "pipe"],
      },
    );
    const exit = once(daemon, "exit");
    let stderr = "";
    daemon.stderr.on("data", (data) => {
      stderr += String(data);
    });
    const client = new CtxmuxClient({ socketPath });
    const channels = new Set<ClipboardChannel>();
    try {
      const runtime = await until(() =>
        client.runtimeInfo().catch(() => undefined),
      );
      assert.equal(
        runtime.capabilities[RUNTIME_CAPABILITY_NATIVE_CLIPBOARD],
        NATIVE_CLIPBOARD_VERSION,
      );
      const spec = {
        ...defineRun("python3", {
          args: [
            "-u",
            "-c",
            String.raw`
import os, select, tty
tty.setraw(0)
os.write(1, b"READY")
output = {
    b'h': b'\x1b]52;c;T0xE\x07',
    b'p': b'\x1b]52;c;',
    b's': b'UEFTVA==\x07',
    b'a': b'\x1b]52;c;TEl',
    b'b': b'WRQ==\x1b\\',
    b'n': b'\x1b]52;c;Tk8=\x07',
    b'u': b'\x1b]52;c;TE9TVA==\x07',
    b'x': b'\x1b]52;c;RVhFQw==\x07',
    b'z': b'\x1b]52;c;TkVX\x07',
    b'r': b'\x1b]52;c;?\x07HEALTHY',
    b'm': b'\x1b]11;#132435\x07\x1b]111\x07',
    b'g': b'\x1b]52;c;R0FQ\x07',
}
while True:
    key = os.read(0, 1)
    if key == b'q' or not key:
        break
    if key == b'c':
        os.write(1, b'\x1b]11;?\x1b')
        assert not select.select([0], [], [], 0.05)[0], 'reply before complete ST'
        os.write(1, b'\\')
        expected = b'\x1b]11;rgb:0a0a/0b0b/0c0c\x1b\\'
        reply = b''
        while len(reply) < len(expected):
            reply += os.read(0, len(expected) - len(reply))
        assert reply == expected
        os.write(1, b'COLOR')
    else:
        os.write(1, output[key])
`,
          ],
        }),
        terminal_replies: {
          xterm_sixel_with_default_colors: {
            foreground: [1, 2, 3],
            background: [4, 5, 6],
          },
        },
      } satisfies Parameters<typeof client.startWithClipboard>[0];
      const key = clipboardKey();
      const wrong = clipboardKey();
      const operation = createOperationKey();
      const run = await client.startWithClipboard(spec, key, operation);
      const neighbor = await client.start(spec);
      assert.equal(
        (await client.startWithClipboard(spec, key, operation)).id,
        run.id,
      );
      await assert.rejects(
        client.startWithClipboard(spec, wrong, operation),
        hasCode("clipboard_unauthorized"),
      );
      await assert.rejects(
        client.openClipboard(neighbor.id, key),
        hasCode("clipboard_unauthorized"),
      );
      await assert.rejects(
        client.openClipboard(run.id, wrong),
        hasCode("clipboard_unauthorized"),
      );
      assert.equal(
        JSON.stringify(await client.status(run.id)).includes(key),
        false,
      );
      const readHead = (id: typeof run.id, expected: number) =>
        until(async () => {
          const state = await client.status(id);
          return state.latest_output_bytes === expected ? state : undefined;
        });
      let original = "READY";
      let inputHead = 0;
      await readHead(run.id, original.length);
      async function output(
        input: string,
        bytes: string,
      ): Promise<ClipboardRange> {
        const start_byte = original.length;
        const accepted = await client.input(run.id, input);
        assert.deepEqual(accepted.receipt.range, {
          start_byte: inputHead,
          end_byte: inputHead + 1,
        });
        inputHead = accepted.receipt.range.end_byte;
        original += bytes;
        await readHead(run.id, original.length);
        return { start_byte, end_byte: original.length };
      }
      const beforePalette = await client.attachTerminalRead(run.id);
      assert.equal(beforePalette.snapshot.terminal.type, "basic_vt");
      const stale = beforePalette.snapshot.terminal.checkpoint.read_position;
      assert.ok(stale);
      await beforePalette.detach();
      const palette = {
        foreground: [1, 2, 3],
        background: [10, 11, 12],
      } satisfies Parameters<typeof client.setTerminalDefaultColors>[2];
      assert.deepEqual(
        await client.setTerminalDefaultColors(run.id, original.length, palette),
        palette,
      );
      await assert.rejects(
        client.attachTerminalRead(run.id, stale),
        hasCode("terminal_read_unavailable"),
      );
      await assert.rejects(
        client.readTerminalDelta(run.id, stale),
        hasCode("terminal_read_unavailable"),
      );
      const pinned = await client.attachTerminalRead(run.id);
      assert.equal(pinned.snapshot.terminal.type, "basic_vt");
      const position = pinned.snapshot.terminal.checkpoint.read_position;
      assert.ok(position);
      assert.equal(position.through_byte, original.length);
      assert.deepEqual(pinned.snapshot.terminal_default_colors, palette);
      await pinned.detach();
      await until(async () =>
        (await client.status(run.id)).attachments === 0 ? true : undefined,
      );
      const query = "\x1b]11;?\x1b\\";
      const reply = "\x1b]11;rgb:0a0a/0b0b/0c0c\x1b\\";
      const probe = await output("c", query + "COLOR");
      const replied = await client.observeTerminalReplies(
        run.id,
        probe.start_byte,
      );
      assert.equal(replied.observation.process_id, run.pid);
      assert.deepEqual(replied.observation.replies, [
        {
          query_start_byte: probe.start_byte,
          query_end_byte: probe.start_byte + query.length,
          outcome: {
            state: "applied",
            applied_range: {
              start_byte: inputHead,
              end_byte: inputHead + reply.length,
            },
          },
        },
      ]);
      inputHead += reply.length;
      assert.equal(replied.observation.applied_input_bytes, inputHead);

      const old = await output("h", command("T0xE"));
      const prefix = await output("p", "\x1b]52;c;");
      const race = await Promise.allSettled([
        client.openClipboard(run.id, key),
        new CtxmuxClient({ socketPath }).openClipboard(run.id, key),
      ]);
      const winners = race.flatMap((result) =>
        result.status === "fulfilled" ? [result.value] : [],
      );
      assert.equal(winners.length, 1);
      let lane = winners[0]!;
      channels.add(lane);
      assert.equal(lane.throughByte, prefix.end_byte);
      await assert.rejects(
        client.openClipboard(run.id, key),
        hasCode("clipboard_busy"),
      );
      const view = await client.attachTerminalRead(run.id, position);
      assert.equal(view.snapshot.terminal.type, "basic_vt");
      assert.deepEqual(
        view.snapshot.terminal.checkpoint.read_position,
        position,
      );
      assert.deepEqual(view.snapshot.terminal_default_colors, palette);
      assert.deepEqual(
        Buffer.concat(view.snapshot.replay.chunks.map(({ data }) => data)),
        Buffer.from(original.slice(position.through_byte)),
      );
      await view.detach();
      await output("s", "UEFTVA==\x07");
      const first = await output("a", "\x1b]52;c;TEl");
      const end = await output("b", "WRQ==\x1b\\");
      const offered = await lane.next();
      assert.deepEqual(offered, {
        range: { start_byte: first.start_byte, end_byte: end.end_byte },
        selection: "c",
        encoded: "TElWRQ==",
      });
      await lane.settle("applied");
      assert.equal(
        (await client.observeClipboard(run.id, key, offered.range)).outcome,
        "applied",
      );
      assert.equal(
        (await client.observeClipboard(run.id, key, old)).outcome,
        null,
      );
      await assert.rejects(
        client.observeClipboard(run.id, wrong, offered.range),
        hasCode("clipboard_unauthorized"),
      );
      // Both replay paths may carry active bytes. Neither may authorize a
      // second live reply or a second host action.
      const delta = await client.readTerminalDelta(run.id, position);
      assert.deepEqual(
        Buffer.from(delta.chunk!.data),
        Buffer.from(original.slice(position.through_byte)),
      );
      assert.equal(delta.terminal?.next_position.through_byte, original.length);
      const interval = await client.readOutputRange(
        run.id,
        offered.range.start_byte,
        offered.range.end_byte,
      );
      assert.deepEqual(
        Buffer.from(interval.chunk!.data),
        Buffer.from(
          original.slice(offered.range.start_byte, offered.range.end_byte),
        ),
      );
      assert.equal((await client.status(run.id)).attachments, 0);
      const reattached = await client.attachTerminalRead(run.id, position);
      assert.deepEqual(
        Buffer.concat(
          reattached.snapshot.replay.chunks.map(({ data }) => data),
        ),
        Buffer.from(original.slice(position.through_byte)),
      );
      await reattached.detach();
      assert.deepEqual(
        (await client.observeTerminalReplies(run.id, probe.start_byte))
          .observation.replies,
        replied.observation.replies,
      );
      const refused = await output("n", command("Tk8="));
      assert.deepEqual((await lane.next()).range, refused);
      await lane.settle("not_applied");
      assert.equal(
        (await client.observeClipboard(run.id, key, refused)).outcome,
        "not_applied",
      );

      const lost = await output("u", command("TE9TVA=="));
      assert.deepEqual((await lane.next()).range, lost);
      const abandoned = await output("g", command("R0FQ"));
      lane.close();
      lane = await until(() =>
        client.openClipboard(run.id, key).catch((error: unknown) => {
          if (
            hasCode("clipboard_busy")(error) ||
            hasCode("control_backpressure")(error)
          )
            return undefined;
          throw error;
        }),
      );
      channels.add(lane);
      assert.equal(lane.throughByte, abandoned.end_byte);
      assert.equal(
        (await client.observeClipboard(run.id, key, lost)).outcome,
        "unknown",
      );
      assert.equal(
        (await client.observeClipboard(run.id, key, abandoned)).outcome,
        "not_applied",
      );

      await output("m", "\x1b]11;#132435\x07\x1b]111\x07");
      await assert.rejects(
        client.attachTerminalRead(run.id, position),
        hasCode("terminal_read_unavailable"),
      );
      await assert.rejects(
        client.readTerminalDelta(run.id, position),
        hasCode("terminal_read_unavailable"),
      );
      const beforeExec = await client.attachTerminalRead(run.id);
      assert.equal(beforeExec.snapshot.terminal.type, "basic_vt");
      assert.deepEqual(beforeExec.snapshot.terminal_default_colors, palette);
      const execPosition =
        beforeExec.snapshot.terminal.checkpoint.read_position;
      assert.ok(execPosition);
      await beforeExec.detach();
      const handoff = await output("x", command("RVhFQw=="));
      assert.deepEqual((await lane.next()).range, handoff);
      assert.equal(daemon.kill("SIGHUP"), true);
      await until(async () =>
        stderr.includes("adopted inherited listener for handoff")
          ? true
          : undefined,
      );
      assert.deepEqual(await client.runtimeInfo(), runtime);
      assert.equal((await client.status(run.id)).pid, run.pid);
      await assert.rejects(
        client.attachTerminalRead(run.id, execPosition),
        hasCode("terminal_read_unavailable"),
      );
      lane.close();
      assert.equal(
        (await client.observeClipboard(run.id, key, handoff)).outcome,
        "unknown",
      );
      assert.equal(
        (await client.observeClipboard(run.id, key, offered.range)).outcome,
        "applied",
      );
      await assert.rejects(
        client.openClipboard(run.id, wrong),
        hasCode("clipboard_unauthorized"),
      );
      lane = await client.openClipboard(run.id, key);
      channels.add(lane);
      assert.equal(lane.throughByte, handoff.end_byte);
      const historical = await client.readOutputRange(
        run.id,
        lost.start_byte,
        lost.end_byte,
      );
      assert.equal(
        Buffer.from(historical.chunk!.data).toString(),
        command("TE9TVA=="),
      );
      assert.equal(
        (await client.observeClipboard(run.id, key, lost)).outcome,
        "unknown",
      );
      const fresh = await output("z", command("TkVX"));
      assert.deepEqual((await lane.next()).range, fresh);
      await lane.settle("unknown");
      assert.equal(
        (await client.observeClipboard(run.id, key, fresh)).outcome,
        "unknown",
      );
      const read = await output("r", command("?") + "HEALTHY");
      assert.equal(
        (await client.observeClipboard(run.id, key, read)).outcome,
        null,
      );
      await client.input(neighbor.id, "r");
      await readHead(
        neighbor.id,
        "READY".length + command("?").length + "HEALTHY".length,
      );
      const raw = await client.attach(run.id);
      assert.deepEqual(
        Buffer.concat(raw.snapshot.replay.chunks.map(({ data }) => data)),
        Buffer.from(original),
      );
      await raw.detach();
      await client.input(run.id, "q");
      await client.input(neighbor.id, "q");
      await until(async () =>
        (await client.status(run.id)).state.type === "exited"
          ? true
          : undefined,
      );
      lane.close();
      const archive = await client.attach(run.id);
      assert.deepEqual(
        Buffer.concat(archive.snapshot.replay.chunks.map(({ data }) => data)),
        Buffer.from(original),
      );
      for await (const event of archive.events()) {
        assert.ok(event.type === "exited" || event.type === "service_changed");
      }
      const assertClosedReceipts = async () => {
        assert.equal(
          (await client.observeClipboard(run.id, key, offered.range)).outcome,
          "applied",
        );
        assert.equal(
          (await client.observeClipboard(run.id, key, fresh)).outcome,
          "unknown",
        );
        const terminal = await client.observeTerminalReplies(
          run.id,
          probe.start_byte,
        );
        assert.equal(terminal.observation.process_id, run.pid);
        assert.deepEqual(
          terminal.observation.replies,
          replied.observation.replies,
        );
      };
      await assertClosedReceipts();
      const beforeClosedExec = stderr.length;
      assert.equal(daemon.kill("SIGHUP"), true);
      await until(async () =>
        stderr
          .slice(beforeClosedExec)
          .includes("adopted inherited listener for handoff")
          ? true
          : undefined,
      );
      assert.deepEqual(await client.runtimeInfo(), runtime);
      await assertClosedReceipts();

      console.log(
        "clipboard original evidence",
        JSON.stringify({
          runtime,
          daemonPid: daemon.pid,
          runId: run.id,
          pid: run.pid,
          rawBytes: original.length,
          colorReply: replied.observation.replies[0],
          readPosition: position,
          old,
          offered: offered.range,
          refused,
          lost,
          abandoned,
          handoff,
          fresh,
        }),
      );
    } catch (error) {
      console.error(stderr);
      throw error;
    } finally {
      for (const lane of channels) lane.close();
      daemon.kill("SIGINT");
      await exit;
      await rm(directory, { recursive: true });
    }
  },
);
