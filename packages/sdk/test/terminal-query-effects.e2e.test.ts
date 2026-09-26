import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import test from "node:test";
import {
  CtxmuxClient,
  defineRun,
  inputOperationKey,
  NATIVE_TERMINAL_REPLY_VERSION,
  RUNTIME_CAPABILITY_NATIVE_TERMINAL_REPLIES,
  TerminalReplyProjector,
  type Attachment,
  type TerminalReplyProfile,
  type TerminalReplyReceipt,
} from "@ctxmux/sdk";

const daemonBinary = process.env.CTXMUXD_BIN;
const cliBinary = process.env.CTXMUX_BIN;
assert.ok(daemonBinary && cliBinary, "select the candidate daemon and CLI");

const cpr = "\x1b[6n";
const privateCpr = "\x1b[?6n";
const sgrStatus = "\x1bP$qm\x1b\\";
const sgrReply = "\x1bP1$r0m\x1b\\";
const cursor = "\x1b[5;6H";
const profile = {
  xterm_sixel_with_default_colors: {
    foreground: [1, 2, 3],
    background: [4, 5, 6],
  },
} satisfies TerminalReplyProfile;

const fixture = String.raw`
import os, sys, tty
tty.setraw(0)
inputs = open(sys.argv[1], "wb", buffering=0)
outputs = {
    b'A': b'\x1b[5;6H\x1b[6n\x1b[?6n\x1b[31m\x1bP$qm\x1b\\',
    b'B': b'\x1bP$qm\x1b',
    b'C': b'\\',
    b'D': b'\x1bP$qm\x18\x1b\\\x1bP$qm\x1a\x1b\\',
    b'E': b'\x1bP$qm\x1b7\x1bP$qm\x07\x1b\\\x1bP$qr\x1b\\',
    b'F': b'\x1bP$q',
    b'G': b'm\x1b\\',
    b'H': b'\x1b[5;6H\x1b[?',
    b'I': b'6n',
    b'J': b'ALIVE',
    b'K': b'[m',
}
os.write(1, b'READY')
while True:
    data = os.read(0, 4096)
    if not data: break
    inputs.write(data)
    for value in data:
        key = bytes([value])
        if key == b'Q': sys.exit(0)
        if key in outputs: os.write(1, outputs[key])
`;

async function until<T>(read: () => Promise<T | undefined>): Promise<T> {
  const deadline = performance.now() + 8000;
  do {
    const result = await read();
    if (result !== undefined) return result;
    await delay(10);
  } while (performance.now() < deadline);
  assert.fail("isolated PTY condition was not observed");
}

// The child signals milestones out of band. No viewer or status request
// drives either query, and a duplicate answer would consume the user's key.
const detachedQueries = String.raw`
import os, select, signal, socket, sys, tty
signal.alarm(8)
tty.setraw(0)
witness = socket.socket(socket.AF_UNIX)
witness.connect(sys.argv[1])
def expect(data):
    while data:
        chunk = os.read(0, len(data))
        assert chunk and data.startswith(chunk), (data, chunk)
        data = data[len(chunk):]
os.write(1, b'Z\x1b[5n')
expect(b'\x1b[0n')
os.write(1, b'\x1b[?6')
assert not select.select([0], [], [], .05)[0]
os.write(1, b'n')
if sys.argv[2] == 'legacy':
    assert not select.select([0], [], [], .12)[0]
    witness.sendall(b'waiting\n')
expect(b'\x1b[?1;2R')
witness.sendall(b'answered\n')
expect(b'K')
os.write(1, b'K')
expect(b'Q')
`;

async function checkDetachedQueries(
  client: CtxmuxClient,
  directory: string,
  mode: "legacy" | "native",
) {
  const path = join(directory, mode + ".sock");
  const server = createServer();
  server.listen(path);
  await once(server, "listening");
  let witness: Socket | undefined;
  try {
    const connected = once(server, "connection", {
      signal: AbortSignal.timeout(8000),
    });
    const run = await client.start({
      ...defineRun("python3", {
        args: ["-u", "-c", detachedQueries, path, mode],
      }),
      terminal_replies: mode === "legacy" ? "xterm_sixel_identity" : profile,
    });
    const [socket] = (await connected) as [Socket];
    witness = socket;
    socket.setTimeout(8000, () => socket.destroy());
    const milestones = createInterface({ input: socket })[
      Symbol.asyncIterator
    ]();
    const observe = async (after: number) =>
      (await client.observeTerminalReplies(run.id, after)).observation;
    const range = { start_byte: 4, end_byte: 11 };
    if (mode === "legacy") {
      assert.equal((await milestones.next()).value, "waiting");
      const pending = await observe(5);
      assert.equal(pending.through_output_byte, 10);
      assert.deepEqual(pending.replies, []);
      assert.equal(pending.applied_input_bytes, 4);
      assert.equal((await client.status(run.id)).attachments, 0);
      // Only the old profile needs a host to supply the private CPR.
      assert.deepEqual(
        (await client.input(run.id, "\x1b[?1;2R")).receipt.range,
        range,
      );
    }
    assert.equal((await milestones.next()).value, "answered");
    const before = await observe(0);
    assert.equal(before.process_id, run.pid);
    assert.equal(before.through_output_byte, 10);
    assert.equal(before.applied_input_bytes, 11);
    assert.equal((await client.status(run.id)).attachments, 0);
    const first = before.replies[0];
    assert.equal(first?.query_end_byte, 5);
    assert.deepEqual(first?.outcome, {
      state: "applied",
      applied_range: { start_byte: 0, end_byte: 4 },
    });
    const extra =
      mode === "legacy"
        ? []
        : [
            {
              query_start_byte: 5,
              query_end_byte: 10,
              outcome: { state: "applied", applied_range: range },
            },
          ];
    assert.deepEqual(before.replies.slice(1), extra);
    assert.deepEqual((await observe(5)).replies, extra);

    const raw = await client.attach(run.id, 0);
    assert.deepEqual(
      Buffer.concat(raw.snapshot.replay.chunks.map(({ data }) => data)),
      Buffer.from("Z\x1b[5n" + privateCpr),
    );
    await raw.detach();
    const view = await client.attachTerminalRead(run.id);
    try {
      assert.deepEqual(await observe(0), before);
      assert.deepEqual((await client.input(run.id, "K")).receipt.range, {
        start_byte: 11,
        end_byte: 12,
      });
      let event = await view.nextEvent();
      while (event?.type === "service_changed") event = await view.nextEvent();
      assert.ok(event?.type === "output");
      assert.equal(event.chunk.start_byte, 10);
      assert.deepEqual(Buffer.from(event.chunk.data), Buffer.from("K"));
      assert.deepEqual(await observe(0), {
        ...before,
        through_output_byte: 11,
        applied_input_bytes: 12,
      });
    } finally {
      await view.detach();
    }
    await client.input(run.id, "Q");
    const exited = await until(async () => {
      const info = await client.status(run.id);
      return info.state.type === "exited" ? info.state : undefined;
    });
    assert.equal(exited.code, 0);
    console.log("detached queries", mode, JSON.stringify(before));
  } finally {
    witness?.destroy();
    server.close();
  }
}

test(
  "Native handles exactly the declared live private CPR and SGR status requests",
  { timeout: 40000 },
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "ctxmux-query-"));
    const socketPath = join(directory, "r.sock");
    const daemon = spawn(
      daemonBinary,
      ["--socket", socketPath, "--state-dir", join(directory, "state")],
      { stdio: ["ignore", "ignore", "pipe"] },
    );
    const exit = once(daemon, "exit");
    let stderr = "";
    daemon.stderr.on("data", (data) => {
      stderr += String(data);
    });
    const client = new CtxmuxClient({ socketPath });
    try {
      const runtime = await until(() =>
        client.runtimeInfo().catch(() => undefined),
      );
      assert.equal(
        runtime.capabilities[RUNTIME_CAPABILITY_NATIVE_TERMINAL_REPLIES],
        NATIVE_TERMINAL_REPLY_VERSION,
      );
      const start = (selected: TerminalReplyProfile, witness: string) =>
        client.start({
          ...defineRun("python3", {
            args: ["-u", "-c", fixture, witness],
          }),
          terminal_replies: selected,
        });

      await checkDetachedQueries(client, directory, "legacy");
      await checkDetachedQueries(client, directory, "native");

      const witness = join(directory, "input");
      const run = await start(profile, witness);
      let original = "READY";
      let input = "";
      const receipts: TerminalReplyReceipt[] = [];
      const through = (id: typeof run.id, expected: number) =>
        until(async () => {
          const state = await client.status(id);
          return state.durable_output_bytes === expected ? state : undefined;
        });
      async function output(key: string, bytes: string) {
        const start = original.length;
        assert.deepEqual((await client.input(run.id, key)).receipt.range, {
          start_byte: input.length,
          end_byte: input.length + 1,
        });
        input += key;
        original += bytes;
        await through(run.id, original.length);
        return start;
      }

      function replied(end: number, bytes: string, start?: number) {
        receipts.push({
          ...(start === undefined ? {} : { query_start_byte: start }),
          query_end_byte: end,
          outcome: {
            state: "applied",
            applied_range: {
              start_byte: input.length,
              end_byte: input.length + bytes.length,
            },
          },
        });
        input += bytes;
      }

      async function check() {
        const observed = await until(async () => {
          const { observation } = await client.observeTerminalReplies(
            run.id,
            0,
          );
          if (
            observation.through_output_byte >= original.length &&
            !observation.replies.some(
              ({ outcome }) => outcome.state === "pending",
            )
          ) {
            return observation;
          }
          return undefined;
        });
        assert.equal(observed.process_id, run.pid);
        assert.equal(observed.through_output_byte, original.length);
        assert.deepEqual(observed.replies, receipts);
        assert.equal(observed.applied_input_bytes, input.length);
        assert.deepEqual(
          await until(async () => {
            const bytes = await readFile(witness);
            return bytes.length >= input.length ? bytes : undefined;
          }),
          Buffer.from(input),
        );
      }

      async function execAtCut() {
        const previous = stderr.length;
        assert.ok(daemon.kill("SIGHUP"));
        await until(async () =>
          stderr
            .slice(previous)
            .includes("adopted inherited listener for handoff")
            ? true
            : undefined,
        );
        assert.deepEqual(await client.runtimeInfo(), runtime);
        assert.equal((await client.status(run.id)).pid, run.pid);
        await check();
      }

      const before = await through(run.id, original.length);
      assert.equal(before.attachments, 0);
      const styled = "\x1b[31m";
      const startA = await output(
        "A",
        cursor + cpr + privateCpr + styled + sgrStatus,
      );
      const cprEnd = startA + cursor.length + cpr.length;
      replied(cprEnd, "\x1b[5;6R", cprEnd - cpr.length);
      replied(cprEnd + privateCpr.length, "\x1b[?5;6R", cprEnd);
      replied(original.length, sgrReply, original.length - sgrStatus.length);
      await check();

      const crossed = {
        daemonInstance: runtime.daemonInstanceId,
        operationKey: inputOperationKey(),
        runId: run.id,
        expectedByte: input.length - sgrReply.length,
        cursorPolicy: "allow_terminal_replies",
        data: "J",
      } as const;
      const physicalRange = {
        start_byte: input.length,
        end_byte: input.length + 1,
      };
      assert.deepEqual(
        (await client.recoverableInput(crossed)).receipt,
        physicalRange,
      );
      input += "J";
      original += "ALIVE";
      await through(run.id, original.length);
      assert.deepEqual(await client.observeInputReceipt(crossed), {
        state: "applied",
        range: physicalRange,
      });
      await check();

      const startB = await output("B", sgrStatus.slice(0, -1));
      await check();
      // The original decoder must carry the first byte of ST into the incoming image.
      await execAtCut();
      await output("C", sgrStatus.slice(-1));
      replied(original.length, sgrReply, startB);
      await check();

      await output("D", "\x1bP$qm\x18\x1b\\\x1bP$qm\x1a\x1b\\");
      await output("E", "\x1bP$qm\x1b7\x1bP$qm\x07\x1b\\\x1bP$qr\x1b\\");
      await check();

      const startF = await output("F", "\x1bP$q");
      await execAtCut();
      await output("G", "m\x1b\\");
      replied(original.length, sgrReply, startF);
      await check();

      await output("H", cursor + "\x1b[?");
      await execAtCut();
      await output("I", "6n");
      replied(
        original.length,
        "\x1b[?5;6R",
        original.length - privateCpr.length,
      );
      await check();

      const raw = await client.attach(run.id);
      assert.deepEqual(
        Buffer.concat(raw.snapshot.replay.chunks.map(({ data }) => data)),
        Buffer.from(original),
      );
      await raw.detach();
      const view = await client.attachTerminalRead(run.id);
      assert.equal(view.snapshot.terminal.type, "basic_vt");
      await view.detach();
      await output("J", "ALIVE");
      await check();

      const projectedView = await client.attachTerminalRead(run.id);
      const originalView = await client.attach(run.id, original.length);
      const originalEvents = originalView.events();
      const projectedEvents = projectedView.events();
      const projector = new TerminalReplyProjector();
      const readSpan = async (
        events: ReturnType<Attachment["events"]>,
        presented: boolean,
      ) => {
        const pieces: Buffer[] = [];
        for (;;) {
          const event = (await events.next()).value;
          assert.ok(event, "live output stream ended");
          if (event.type !== "output") continue;
          if (presented) {
            const projection = projector.apply(event);
            assert.ok(projection);
            pieces.push(Buffer.from(projection.data));
            if (event.chunk.end_byte >= original.length) {
              return {
                bytes: Buffer.concat(pieces),
                through: projection.throughByte,
              };
            }
          } else {
            assert.equal(event.terminal_reply_projection, undefined);
            pieces.push(Buffer.from(event.chunk.data));
            if (event.chunk.end_byte >= original.length) {
              return {
                bytes: Buffer.concat(pieces),
                through: event.chunk.end_byte,
              };
            }
          }
        }
      };
      const project = async (
        key: string,
        rawBytes: string,
        projected: string,
      ) => {
        const start = await output(key, rawBytes);
        const [rawSpan, terminalSpan] = await Promise.all([
          readSpan(originalEvents, false),
          readSpan(projectedEvents, true),
        ]);
        assert.deepEqual(rawSpan, {
          bytes: Buffer.from(rawBytes),
          through: original.length,
        });
        assert.deepEqual(terminalSpan, {
          bytes: Buffer.from(projected),
          through: original.length,
        });
        return start;
      };
      // Suppress xterm at the first ESC without committing a PTY reply yet.
      const cancelled = sgrStatus.slice(0, -2) + "\x18\x1b";
      const splitStart = await project("B", sgrStatus.slice(0, -1), cancelled);
      await check();
      await project("C", "\\", "\\");
      replied(original.length, sgrReply, splitStart);
      await check();
      await project("B", sgrStatus.slice(0, -1), cancelled);
      await project("K", "[m", "[m");
      await check();
      await projectedView.detach();
      await originalView.detach();

      // Standalone CLI creation. With no attachment the child must get its
      // first response. A real TTY can then attach without owning the effects.
      const physical = spawnSync(
        "python3",
        [
          "-c",
          String.raw`
import os, pty, subprocess, sys, select, time, tty
cli = [sys.argv[1], "--socket", sys.argv[2]]
program = r"""
import os, tty
tty.setraw(0)
def expect(data):
    got = b''
    while len(got) < len(data):
        got += os.read(0,len(data)-len(got))
    assert got == data, got
os.write(1,b'\x1b[?6n')
expect(b'\x1b[?1;1R')
os.write(1,b'READY')
expect(b'!')
os.write(1,b'\x1bP$qm\x1b\\\x1b]52;c;YQ==\x07\x1b]10;?\x1b\\')
expect(b'\x1bP1$r0m\x1b\\\x1b]10;rgb:0101/0202/0303\x1b\\')
os.write(1,b'VERIFIED')
"""
rid = subprocess.check_output(cli+['start','--terminal-replies',sys.argv[3],'--',sys.executable,'-c',program]).strip().decode()
master,slave=pty.openpty()
def read_until(token):
    data=b''
    while token not in data:
        assert select.select([master],[],[],4)[0], data
        data+=os.read(master,8192)
    return data
try:
    tty.setraw(slave)
    # Wait for the unobserved reply before attaching.
    end=time.monotonic()+4
    while True:
        state=subprocess.check_output(cli+["status",rid],text=True).split("\t")
        if "head="+str(len(b"\x1b[?6nREADY")) in state: break
        assert time.monotonic()<end,state
        time.sleep(.01)
    assert "attachments=0" in state
    with subprocess.Popen(cli+['attach',rid],stdin=slave,stdout=slave,stderr=subprocess.PIPE) as proc:
        try:
            read_until(b'READY')
            os.write(master,b'!')
            display=read_until(b'VERIFIED')
            assert b'\x1bP$qm\x18\x1b\\\x1b]52;c;YQ==\x18\x1b]10;?\x18\x1b\\' in display, display
            assert proc.wait(timeout=4)==0,proc.stderr.read()
        finally:
            if proc.poll() is None: proc.kill()
    raw=subprocess.check_output(cli+['attach',rid])
    assert raw==b'\x1b[?6nREADY\x1bP$qm\x1b\\\x1b]52;c;YQ==\x07\x1b]10;?\x1b\\VERIFIED',raw
finally:
    os.close(master)
    os.close(slave)
`,
          cliBinary,
          socketPath,
          JSON.stringify(profile),
        ],
        { encoding: "utf8", timeout: 12000 },
      );
      assert.equal(physical.status, 0, physical.stderr);

      for (const selected of [
        "native_dsr_da",
        "xterm_sixel_identity",
      ] as const) {
        const path = join(directory, selected);
        const separate = await start(selected, path);
        await through(separate.id, "READY".length);
        await client.input(separate.id, "A");
        await through(
          separate.id,
          "READY".length +
            cursor.length +
            cpr.length +
            privateCpr.length +
            styled.length +
            sgrStatus.length,
        );
        const { observation } = await client.observeTerminalReplies(
          separate.id,
          0,
        );
        assert.equal(observation.replies.length, 1);
        assert.equal(observation.replies[0]?.query_end_byte, cprEnd);
        assert.equal(observation.applied_input_bytes, "A\x1b[5;6R".length);
        await client.input(separate.id, "Q");
        await until(async () =>
          (await client.status(separate.id)).state.type === "exited"
            ? true
            : undefined,
        );
        assert.deepEqual(await readFile(path), Buffer.from("A\x1b[5;6RQ"));
      }
      await client.input(run.id, "Q");
      await until(async () =>
        (await client.status(run.id)).state.type === "exited"
          ? true
          : undefined,
      );
      assert.deepEqual(await readFile(witness), Buffer.from(input + "Q"));
      console.log(
        "native query evidence",
        JSON.stringify({
          protocol: runtime.protocolGeneration,
          replyVersion: NATIVE_TERMINAL_REPLY_VERSION,
          inheritedSameImage: 3,
          rawBytes: original.length,
          inputBytesBeforeQuit: input.length,
          receipts,
        }),
      );
    } catch (error) {
      console.error(stderr);
      throw error;
    } finally {
      daemon.kill("SIGINT");
      await exit;
      await rm(directory, { recursive: true, force: true });
    }
  },
);
