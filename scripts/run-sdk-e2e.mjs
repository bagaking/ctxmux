import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { cargoExecutables } from "./cargo-executables.mjs";

function build(args) {
  const output = execFileSync(
    "cargo",
    [...args, "--locked", "--message-format=json-render-diagnostics"],
    { encoding: "utf8", stdio: ["ignore", "pipe", "inherit"] },
  );
  return cargoExecutables(output);
}

function executable(artifacts, target) {
  const file = artifacts.get(target);
  assert.ok(file, `Cargo did not emit executable ${target}`);
  return file;
}

const [command, ...args] = process.argv.slice(2);
assert.ok(command, "Pass the SDK test command to run with the Cargo binaries");

const bins = build([
  "build",
  "--bins",
  "-p",
  "ctxmux",
  "-p",
  "ctxmux-daemon",
  "-p",
  "ctxmux-test-support",
]);
const testDaemon = executable(
  build(["test", "-p", "ctxmux-daemon", "--lib", "--no-run"]),
  "ctxmux_daemon",
);
const suite = spawnSync(command, args, {
  env: {
    ...process.env,
    CTXMUX_BIN: executable(bins, "ctxmux"),
    CTXMUXD_BIN: executable(bins, "ctxmuxd"),
    CTXMUX_FAKE_SSH_BIN: executable(bins, "fake-ssh"),
    CTXMUX_FIXTURE_BIN: executable(bins, "fixture-executable"),
    CTXMUX_CREATION_TEST_DAEMON: testDaemon,
    CTXMUX_STORAGE_TEST_DAEMON: testDaemon,
  },
  stdio: "inherit",
});
if (suite.error) throw suite.error;
process.exitCode = suite.status ?? 1;
