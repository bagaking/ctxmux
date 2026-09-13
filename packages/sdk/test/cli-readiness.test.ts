import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { once } from "node:events";
import {
  chmod,
  copyFile,
  lstat,
  mkdtemp,
  readFile,
  rm,
  writeFile,
} from "node:fs/promises";
import { createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import test, { type TestContext } from "node:test";
import { CtxmuxClient, defineRun } from "../dist/index.js";

const root = resolve(import.meta.dirname, "../../..");
const cli = process.env.CTXMUX_BIN ?? join(root, "target/debug/ctxmux");
const daemon = process.env.CTXMUXD_BIN ?? join(root, "target/debug/ctxmuxd");

async function runCli(executable: string, socket: string) {
  return await new Promise<{
    code: number | string | null;
    stdout: string;
    stderr: string;
    killed: boolean;
  }>((resolve) => {
    execFile(
      executable,
      ["--socket", socket, "ping"],
      { timeout: 20_000 },
      (error, stdout, stderr) =>
        resolve({
          code: error?.code ?? 0,
          stdout,
          stderr,
          killed: error?.killed ?? false,
        }),
    );
  });
}

async function fixture() {
  const directory = await mkdtemp(join(tmpdir(), "ctxmux-cli-observation-"));
  return { directory, socket: join(directory, "runtime.sock") };
}

test(
  "CLI bounds its first silent Hello without replacing or stopping the listener",
  { timeout: 25_000 },
  async (context) => {
    const { directory, socket } = await fixture();
    const sockets = new Set<Socket>();
    const server = createServer((stream) => {
      sockets.add(stream);
      stream.resume();
      stream.once("close", () => sockets.delete(stream));
    });
    context.after(async () => {
      for (const stream of sockets) stream.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await rm(directory, { recursive: true, force: true });
    });
    server.listen(socket);
    await once(server, "listening");
    const before = await lstat(socket),
      started = performance.now();
    const output = await runCli(cli, socket);
    assert.equal(
      output.killed,
      false,
      "CLI must settle its own reader before the test guard",
    );
    assert.equal(output.code, 1);
    assert.match(output.stderr, /readiness remains unconfirmed/);
    assert.ok(
      performance.now() - started < 18_000,
      "one total fifteen-second observation budget",
    );
    assert.equal((await lstat(socket)).ino, before.ino);
    assert.equal(server.listening, true);
    await new Promise((resolve) => setTimeout(resolve, 30));
    assert.equal(sockets.size, 0, "expired Hello closes its own client socket");
  },
);

async function siblingLauncher(context: TestContext, mode: "silent" | "slow") {
  const { directory, socket } = await fixture();
  const selectedCli = join(directory, "ctxmux"),
    selectedDaemon = join(directory, "ctxmuxd");
  const pidFile = join(directory, "launcher.pid"),
    launches = join(directory, "launches");
  await copyFile(cli, selectedCli);
  await chmod(selectedCli, 0o700);
  await writeFile(
    selectedDaemon,
    `#!${process.execPath}
import { spawn } from 'node:child_process';
import { createServer } from 'node:net';
import { appendFileSync, writeFileSync } from 'node:fs';
writeFileSync(${JSON.stringify(pidFile)},String(process.pid));
appendFileSync(${JSON.stringify(launches)},'launch\\n');
setTimeout(()=>{
  ${mode === "silent" ? `const socket=process.argv[process.argv.indexOf('--socket')+1]; createServer(stream=>{stream.resume();stream.write('{"type":"hello"');}).listen(socket);` : `const child=spawn(${JSON.stringify(daemon)},process.argv.slice(2),{stdio:'ignore'}); child.once('exit',code=>process.exit(code??1));`}
},400);
`,
  );
  await chmod(selectedDaemon, 0o700);
  context.after(async () => {
    const pid = Number(await readFile(pidFile, "utf8").catch(() => ""));
    if (pid > 0) {
      try {
        process.kill(-pid, "SIGINT");
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ESRCH") throw error;
      }
    }
    await rm(directory, { recursive: true, force: true });
  });
  return { socket, selectedCli, pidFile, launches };
}

test(
  "CLI bounds a spawned partial Hello and leaves its unconfirmed child alive",
  { timeout: 25_000 },
  async (context) => {
    const value = await siblingLauncher(context, "silent");
    const output = await runCli(value.selectedCli, value.socket);
    assert.equal(
      output.killed,
      false,
      "spawned Hello must settle before the test guard",
    );
    assert.equal(output.code, 1);
    assert.match(output.stderr, /readiness remains unconfirmed/);
    assert.equal(await readFile(value.launches, "utf8"), "launch\n");
    const pid = Number(await readFile(value.pidFile, "utf8"));
    assert.doesNotThrow(
      () => process.kill(pid, 0),
      "observation timeout is not child shutdown",
    );
    assert.equal((await lstat(value.socket)).isSocket(), true);
  },
);

test(
  "CLI waits for a slow real daemon and reuses its original Run after both CLI processes exit",
  { timeout: 10_000 },
  async (context) => {
    const value = await siblingLauncher(context, "slow");
    const first = await runCli(value.selectedCli, value.socket);
    assert.equal(first.code, 0, first.stderr);
    const client = new CtxmuxClient({ socketPath: value.socket }),
      identity = await client.runtimeInfo();
    const run = await client.start(
      defineRun("/bin/sh", {
        args: [
          "-c",
          'while IFS= read -r line; do printf "%s\\n" "$line"; done',
        ],
      }),
    );
    const second = await runCli(value.selectedCli, value.socket);
    assert.equal(second.code, 0, second.stderr);
    assert.equal(await readFile(value.launches, "utf8"), "launch\n");
    assert.deepEqual(await client.runtimeInfo(), identity);
    assert.equal((await client.status(run.id)).pid, run.pid);
    assert.equal((await client.status(run.id)).state.type, "running");
    await client.stop(await client.prepareStop(run.id));
  },
);
