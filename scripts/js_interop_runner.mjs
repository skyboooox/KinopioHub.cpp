import path from "node:path";
import { pathToFileURL } from "node:url";

const DEFAULT_JS_REPO = "/Users/skybox/Documents/GitHub/KinopioHub.JS";

class UsageError extends Error {}

function splitServers(value) {
  return value
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean);
}

function resolveServers() {
  if (process.env.KINOPIO_NATS_URLS) {
    const servers = splitServers(process.env.KINOPIO_NATS_URLS);
    if (servers.length > 0) {
      return servers;
    }
  }
  if (process.env.KINOPIO_NATS_URL) {
    return [process.env.KINOPIO_NATS_URL];
  }
  return ["wss://demo.nats.io:8443"];
}

function resolveServerSelectionMode() {
  const mode = process.env.KINOPIO_SERVER_SELECTION_MODE;
  if (!mode || mode === "default") {
    return undefined;
  }
  if (["ordered", "random", "latency"].includes(mode)) {
    return mode;
  }
  throw new UsageError(`Unknown KINOPIO_SERVER_SELECTION_MODE: ${mode}`);
}

function resolveTimeoutMs() {
  return Number.parseInt(process.env.KINOPIO_INTEROP_TIMEOUT_MS ?? "10000", 10);
}

function parseHex(hexText) {
  if (hexText.length % 2 !== 0) {
    throw new UsageError("Hex payload must contain an even number of characters");
  }

  const bytes = new Uint8Array(hexText.length / 2);
  for (let index = 0; index < hexText.length; index += 2) {
    bytes[index / 2] = Number.parseInt(hexText.slice(index, index + 2), 16);
  }
  return bytes;
}

function payloadToJson(value) {
  if (value === null || value === undefined) {
    return { kind: "null" };
  }
  if (typeof value === "string") {
    return { kind: "string", value };
  }
  if (value instanceof Uint8Array) {
    const hex = Array.from(value, (byte) => byte.toString(16).padStart(2, "0")).join("");
    return { kind: "bytes", hex, size: value.byteLength };
  }
  if (ArrayBuffer.isView(value)) {
    const bytes = new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
    return payloadToJson(bytes);
  }
  return { kind: "json", value };
}

function parsePayload(args, index) {
  if (index >= args.length) {
    throw new UsageError("Missing payload kind");
  }

  const kind = args[index++];
  if (kind === "empty") {
    return { value: null, nextIndex: index };
  }
  if (index >= args.length) {
    throw new UsageError(`Missing payload value for kind: ${kind}`);
  }

  const raw = args[index++];
  if (kind === "json") {
    return { value: JSON.parse(raw), nextIndex: index };
  }
  if (kind === "string") {
    return { value: raw, nextIndex: index };
  }
  if (kind === "bytes-hex") {
    return { value: parseHex(raw), nextIndex: index };
  }

  throw new UsageError(`Unsupported payload kind: ${kind}`);
}

async function loadKinopioHub() {
  const repoRoot = process.env.KINOPIO_JS_REPO || DEFAULT_JS_REPO;
  const moduleUrl = pathToFileURL(path.join(repoRoot, "kinopio.mjs")).href;
  const module = await import(moduleUrl);
  const KinopioHub = module.KinopioHub ?? module.default;
  if (typeof KinopioHub !== "function") {
    throw new Error(`Unable to load KinopioHub from ${moduleUrl}`);
  }
  return KinopioHub;
}

function makeOptions() {
  const options = {
    servers: resolveServers(),
    debug: false,
    autoRetry: false,
    waitOnFirstConnect: true,
    reconnectTimeout: 3000,
    timeout: 3000,
  };
  const mode = resolveServerSelectionMode();
  if (mode) {
    options.serverSelectionMode = mode;
  }
  return options;
}

function makeBaseResult(command, options) {
  return {
    command,
    servers: options.servers,
    serverSelectionMode: options.serverSelectionMode ?? null,
  };
}

async function withHub(command, runner) {
  const KinopioHub = await loadKinopioHub();
  const options = makeOptions();
  const hub = new KinopioHub(options);
  try {
    await hub.connected(resolveTimeoutMs());
    return await runner(hub, options);
  } finally {
    await hub.dispose().catch(() => {});
  }
}

async function runConnect() {
  return await withHub("connect", async (hub, options) => ({
    ...makeBaseResult("connect", options),
    ok: true,
    state: hub.state,
    isConnected: hub.isConnected,
  }));
}

async function runPublish(args) {
  if (args.length < 3) {
    throw new UsageError("Usage: js_interop_runner.mjs pub <scope> <variable> <payload-kind> [payload-value]");
  }

  const scopeName = args[0];
  const variableName = args[1];
  const { value } = parsePayload(args, 2);
  return await withHub("pub", async (hub, options) => {
    const variable = hub.getScope(scopeName).getVariable(variableName);
    await variable.pub(value);
    return {
      ...makeBaseResult("pub", options),
      ok: true,
      subject: variable.subject,
      published: payloadToJson(value),
      cachedValue: payloadToJson(variable.value),
    };
  });
}

async function runSubscribeOnce(args) {
  if (args.length < 3) {
    throw new UsageError("Usage: js_interop_runner.mjs sub-once <scope> <variable> <timeout-ms>");
  }

  const scopeName = args[0];
  const variableName = args[1];
  const timeoutMs = Number.parseInt(args[2], 10);

  return await withHub("sub-once", async (hub, options) => {
    const variable = hub.getScope(scopeName).getVariable(variableName);
    let timer = null;
    let handle;
    try {
      const result = await new Promise((resolve, reject) => {
        timer = setTimeout(() => reject(new Error("Timed out waiting for subscription payload")), timeoutMs);
        variable
          .sub((data, message) => {
            clearTimeout(timer);
            resolve({
              payload: payloadToJson(data),
              metadata: {
                subject: message.subject,
                reply: message.reply ?? null,
              },
            });
          }, { max: 1 })
          .then((subscription) => {
            handle = subscription;
          })
          .catch(reject);
      });

      return {
        ...makeBaseResult("sub-once", options),
        ok: true,
        subject: variable.subject,
        ...result,
        cachedValue: payloadToJson(variable.value),
      };
    } finally {
      clearTimeout(timer);
      handle?.unsubscribe?.();
    }
  });
}

async function runValueWait(args) {
  if (args.length < 3) {
    throw new UsageError("Usage: js_interop_runner.mjs value-wait <scope> <variable> <timeout-ms>");
  }

  const scopeName = args[0];
  const variableName = args[1];
  const timeoutMs = Number.parseInt(args[2], 10);

  return await withHub("value-wait", async (hub, options) => {
    const variable = hub.getScope(scopeName).getVariable(variableName);
    let timer = null;
    let handle;
    try {
      const result = await new Promise((resolve, reject) => {
        timer = setTimeout(() => reject(new Error("Timed out waiting for value update")), timeoutMs);
        variable
          .sub((data) => {
            clearTimeout(timer);
            resolve(payloadToJson(data));
          }, { max: 1 })
          .then((subscription) => {
            handle = subscription;
          })
          .catch(reject);
      });

      return {
        ...makeBaseResult("value-wait", options),
        ok: true,
        subject: variable.subject,
        received: result,
        cachedValue: payloadToJson(variable.value),
      };
    } finally {
      clearTimeout(timer);
      handle?.unsubscribe?.();
    }
  });
}

async function runRequest(args) {
  if (args.length < 3) {
    throw new UsageError("Usage: js_interop_runner.mjs req <scope> <variable> <payload-kind> [payload-value]");
  }

  const scopeName = args[0];
  const variableName = args[1];
  const { value } = parsePayload(args, 2);

  return await withHub("req", async (hub, options) => {
    const variable = hub.getScope(scopeName).getVariable(variableName);
    const response = await variable.req(value, { timeout: resolveTimeoutMs() });
    return {
      ...makeBaseResult("req", options),
      ok: true,
      subject: variable.subject,
      request: payloadToJson(value),
      response: payloadToJson(response),
    };
  });
}

async function waitForServiceRequest(args, handlerFactory) {
  if (args.length < 2) {
    throw new UsageError("Usage: js_interop_runner.mjs <serve-once|serve-error-once> <scope> <variable> ...");
  }

  const scopeName = args[0];
  const variableName = args[1];

  return await withHub("serve-once", async (hub, options) => {
    const variable = hub.getScope(scopeName).getVariable(variableName);
    let timer = null;
    let handle;
    let observedRequest = null;
    let observedMessage = null;

    const finished = new Promise((resolve, reject) => {
      timer = setTimeout(() => reject(new Error("Timed out waiting for service request")), resolveTimeoutMs());
      variable
        .serve(async (request, message) => {
          observedRequest = request;
          observedMessage = message;
          clearTimeout(timer);
          const handler = handlerFactory();
          const response = await handler(request, message);
          setTimeout(() => resolve(null), 0);
          return response;
        })
        .then((subscription) => {
          handle = subscription;
        })
        .catch(reject);
    });

    try {
      await finished;
      return {
        ...makeBaseResult("serve-once", options),
        ok: true,
        subject: variable.subject,
        request: payloadToJson(observedRequest),
        metadata: {
          subject: observedMessage?.subject ?? variable.subject,
          reply: observedMessage?.reply ?? null,
        },
      };
    } finally {
      clearTimeout(timer);
      handle?.unsubscribe?.();
    }
  });
}

async function runServeOnce(args) {
  if (args.length < 3) {
    throw new UsageError("Usage: js_interop_runner.mjs serve-once <scope> <variable> <payload-kind> [payload-value]");
  }

  const { value } = parsePayload(args, 2);
  return await waitForServiceRequest(args, () => async () => value);
}

async function runServeErrorOnce(args) {
  if (args.length < 3) {
    throw new UsageError("Usage: js_interop_runner.mjs serve-error-once <scope> <variable> <message>");
  }

  const message = args[2];
  return await waitForServiceRequest(args, () => async () => {
    throw new Error(message);
  });
}

async function main() {
  const [, , command, ...args] = process.argv;
  if (!command) {
    throw new UsageError("Usage: js_interop_runner.mjs <connect|pub|sub-once|value-wait|req|serve-once|serve-error-once> ...");
  }

  let result;
  switch (command) {
    case "connect":
      result = await runConnect();
      break;
    case "pub":
      result = await runPublish(args);
      break;
    case "sub-once":
      result = await runSubscribeOnce(args);
      break;
    case "value-wait":
      result = await runValueWait(args);
      break;
    case "req":
      result = await runRequest(args);
      break;
    case "serve-once":
      result = await runServeOnce(args);
      break;
    case "serve-error-once":
      result = await runServeErrorOnce(args);
      break;
    default:
      throw new UsageError(`Unknown command: ${command}`);
  }

  console.log(JSON.stringify(result));
}

main().catch((error) => {
  console.log(JSON.stringify({
    ok: false,
    error: error?.message ?? String(error),
  }));
  process.exit(1);
});
