import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
  CtxmuxClient,
  CtxmuxUnsupportedCapabilityError,
  createOperationKey,
  PROTOCOL_VERSION,
  RUNTIME_CAPABILITY_CREATION_RETIREMENT,
  type RuntimeIdentity,
} from "../src/index.ts";
import { validateServerFrame } from "../src/validation.ts";
const key = createOperationKey("exact original key");
const runtime: RuntimeIdentity = {
  daemonInstanceId: "ea519054-5e27-4ed3-acbc-a0c947e82aeb",
  runtimeId: "2e6b89bf-e193-4a1f-8c9e-e55c9b66dcb2",
  runtimeIdPersistence: "state_dir",
  buildId: "ctxmuxd/test",
  protocolGeneration: PROTOCOL_VERSION,
  platform: "macos",
  arch: "aarch64",
  capabilities: { [RUNTIME_CAPABILITY_CREATION_RETIREMENT]: 1 },
};
async function endpoint(identity: RuntimeIdentity, returnedKey = key) {
  const directory = await mkdtemp(join(tmpdir(), "ctxmux-retirement-wire-"));
  const socketPath = join(directory, "r.sock"),
    sockets = new Set<Socket>(),
    requests: unknown[] = [];
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on("error", () => {});
    socket.on("close", () => sockets.delete(socket));
    let pending = "";
    socket.on("data", (part) => {
      pending += part.toString();
      while (pending.includes("\n")) {
        const index = pending.indexOf("\n"),
          frame = JSON.parse(pending.slice(0, index));
        pending = pending.slice(index + 1);
        const response =
          frame.type === "hello"
            ? { type: "hello", runtime: identity }
            : (() => {
                requests.push(frame.request);
                return {
                  type: "response",
                  response:
                    frame.request.type === "retire_creation"
                      ? {
                          type: "creation_retirement",
                          retirement: {
                            outcome: "retired",
                            operation_key: returnedKey,
                          },
                        }
                      : {
                          type: "creation_retirement_observation",
                          observation: {
                            outcome: "not_retired",
                            operation_key: returnedKey,
                          },
                        },
                };
              })();
        socket.write(JSON.stringify(response) + "\n");
      }
    });
  });
  await new Promise<void>((resolve) => server.listen(socketPath, resolve));
  return {
    socketPath,
    requests,
    close: async () => {
      sockets.forEach((s) => s.destroy());
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await rm(directory, { recursive: true });
    },
  };
}

test("effect and separate read bind exact original key to dispatch Hello", async () => {
  const server = await endpoint(runtime);
  try {
    const client = new CtxmuxClient({ socketPath: server.socketPath });
    assert.deepEqual(await client.retireCreation(key), {
      runtime,
      retirement: { outcome: "retired", operation_key: key },
    });
    assert.deepEqual(await client.observeCreationRetirement(key), {
      runtime,
      observation: { outcome: "not_retired", operation_key: key },
    });
    assert.deepEqual(server.requests, [
      { type: "retire_creation", operation_key: key },
      { type: "observe_creation_retirement", operation_key: key },
    ]);
  } finally {
    await server.close();
  }
});

test("missing optional retirement capability sends no business frame", async () => {
  const server = await endpoint({
    ...runtime,
    runtimeIdPersistence: "daemon",
    capabilities: {},
  });
  try {
    const client = new CtxmuxClient({ socketPath: server.socketPath });
    await assert.rejects(
      client.retireCreation(key),
      CtxmuxUnsupportedCapabilityError,
    );
    await assert.rejects(
      client.observeCreationRetirement(key),
      CtxmuxUnsupportedCapabilityError,
    );
    assert.deepEqual(server.requests, []);
  } finally {
    await server.close();
  }
});

test("both retirement surfaces reject another key without recovery mutation", async () => {
  const server = await endpoint(runtime, createOperationKey("another key"));
  try {
    const client = new CtxmuxClient({ socketPath: server.socketPath });
    await assert.rejects(client.retireCreation(key));
    await assert.rejects(client.observeCreationRetirement(key));
    assert.equal(server.requests.length, 2);
  } finally {
    await server.close();
  }
});

test("retirement validators refuse malformed outcomes, effects in reads and extra facts", () => {
  for (const [type, field] of [
    ["creation_retirement", "retirement"],
    ["creation_retirement_observation", "observation"],
  ]) {
    validateServerFrame({
      type: "response",
      response: { type, [field!]: { outcome: "retired", operation_key: key } },
    });
    for (const value of [
      { outcome: "unknown", operation_key: key },
      { outcome: "retired", operation_key: "" },
      { outcome: "retired", operation_key: key, repaired: true },
    ]) {
      assert.throws(() =>
        validateServerFrame({
          type: "response",
          response: { type, [field!]: value },
        }),
      );
    }
  }
  assert.throws(() =>
    validateServerFrame({
      type: "response",
      response: {
        type: "creation_retirement",
        retirement: { outcome: "not_retired", operation_key: key },
      },
    }),
  );
});
