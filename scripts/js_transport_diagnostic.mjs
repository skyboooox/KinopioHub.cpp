import fs from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";

const DEFAULT_JS_REPO = "/Users/skybox/Documents/GitHub/KinopioHub.JS";
const DEFAULT_SERVERS = [
  "tls://home.skyboooox.com:14222",
  "tls://hf.skyboooox.com:14222",
  "tls://hub.skyboooox.com:14222",
];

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
  return DEFAULT_SERVERS;
}

const jsRepo = process.env.KINOPIO_JS_REPO || DEFAULT_JS_REPO;
const kinopioPath = path.join(jsRepo, "kinopio.mjs");
const wsTransportPath = path.join(jsRepo, "node_modules", "@nats-io", "nats-core", "lib", "ws_transport.js");

const kinopioSource = await fs.readFile(kinopioPath, "utf8");
const usesWsconnect = kinopioSource.includes('import { wsconnect } from "@nats-io/nats-core";');
const wsTransportModule = await import(pathToFileURL(wsTransportPath).href);
const wsUrlParseFn = wsTransportModule.wsUrlParseFn;

const servers = resolveServers();
const mappings = servers.map((server) => ({
  input: server,
  normalizedByWsTransport: typeof wsUrlParseFn === "function" ? wsUrlParseFn(server) : null,
}));

console.log(JSON.stringify({
  jsRepo,
  kinopioPath,
  wsTransportPath,
  usesWsconnect,
  explanation:
    usesWsconnect
      ? "The external root runtime connects through the websocket transport, so tls:// servers are normalized into websocket URLs before connect."
      : "The external root runtime did not match the expected wsconnect import path.",
  mappings,
}, null, 2));
