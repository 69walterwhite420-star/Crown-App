// The bell-ringer: watches the pinned splitter on Solana and rings the
// crown-index alarm clock (`ingest_hint`) the moment any settlement
// finalizes — so the book updates in seconds for every client: ours, a
// third-party one, or a tab closed halfway through.
//
// Powerless by construction: the hint can only move WHEN the canister next
// reads the chain, never what it finds (crown-core/docs/core-spec.md §5).
// The canister's own watchdog remains the completeness backstop, so this
// service may die at any moment and nothing breaks — records just slow down
// to watchdog speed until it is back.
//
// Env (all required, no baked network values):
//   CROWN_SOLANA_WS       wss endpoint, e.g. wss://api.devnet.solana.com
//   CROWN_SPLITTER        pinned splitter program id, base58
//   CROWN_INDEX_CANISTER  crown-index principal
//   CROWN_IC_HOST         https://icp-api.io, or a local replica URL —
//                         localhost hosts also fetch the replica root key
// Flags:
//   --ring-once   ring ingest_hint once and exit (ops smoke test)
//   --dry-run     subscribe and log events, never ring

import process from "node:process";

import { Actor, HttpAgent } from "@dfinity/agent";
import { IDL } from "@dfinity/candid";
import WebSocket from "ws";

import { RingPlanner } from "./planner";

const RECONNECT_MIN_MS = 1_000;
const RECONNECT_MAX_MS = 60_000;
const KEEPALIVE_MS = 30_000;

function env(name: string): string {
  const value = process.env[name];
  if (!value) {
    console.error(`missing env ${name} (see watcher/main.ts header)`);
    process.exit(1);
  }
  return value;
}

function log(line: string): void {
  console.log(`${new Date().toISOString()} ${line}`);
}

interface CrownIndex {
  ingest_hint(): Promise<void>;
}

async function crownIndex(host: string, canisterId: string): Promise<CrownIndex> {
  const agent = await HttpAgent.create({ host });
  if (/localhost|127\.0\.0\.1/.test(host)) {
    await agent.fetchRootKey();
  }
  const service = IDL.Service({ ingest_hint: IDL.Func([], [], []) });
  return Actor.createActor<CrownIndex>(() => service, { agent, canisterId });
}

async function main(): Promise<void> {
  const wsUrl = env("CROWN_SOLANA_WS");
  const splitter = env("CROWN_SPLITTER");
  const icHost = env("CROWN_IC_HOST");
  const canisterId = env("CROWN_INDEX_CANISTER");
  const ringOnce = process.argv.includes("--ring-once");
  const dryRun = process.argv.includes("--dry-run");

  const index = await crownIndex(icHost, canisterId);
  const ring = async (reason: string): Promise<void> => {
    const started = Date.now();
    try {
      await index.ingest_hint();
      log(`rang ingest_hint (${reason}) in ${Date.now() - started}ms`);
    } catch (error) {
      // Not fatal: the watchdog picks up what a failed ring missed.
      log(`ingest_hint failed (${reason}): ${String(error)}`);
    }
  };

  if (ringOnce) {
    await ring("--ring-once");
    return;
  }

  const planner = new RingPlanner();
  const onEvent = (signature: string): void => {
    log(`splitter activity: ${signature}`);
    if (dryRun) {
      return;
    }
    const plan = planner.event(Date.now());
    if (plan.action === "ring") {
      void ring("event");
    } else if (plan.action === "wait") {
      setTimeout(() => {
        if (planner.trailing(Date.now()).action === "ring") {
          void ring("burst edge");
        }
      }, plan.delayMs);
    }
  };

  let backoff = RECONNECT_MIN_MS;
  const connect = (): void => {
    log(`connecting to ${wsUrl}`);
    const socket = new WebSocket(wsUrl);
    let keepalive: ReturnType<typeof setInterval> | undefined;

    socket.on("open", () => {
      backoff = RECONNECT_MIN_MS;
      socket.send(
        JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "logsSubscribe",
          params: [{ mentions: [splitter] }, { commitment: "finalized" }],
        }),
      );
      keepalive = setInterval(() => socket.ping(), KEEPALIVE_MS);
    });

    socket.on("message", (raw: WebSocket.RawData) => {
      let message: unknown;
      try {
        message = JSON.parse(String(raw));
      } catch {
        return;
      }
      const m = message as {
        id?: number;
        result?: unknown;
        method?: string;
        params?: { result?: { value?: { signature?: string; err?: unknown } } };
      };
      if (m.id === 1) {
        log(`subscribed to splitter ${splitter} (subscription ${String(m.result)})`);
        return;
      }
      if (m.method !== "logsNotification") {
        return;
      }
      const value = m.params?.result?.value;
      // A failed transaction has no effects and emits nothing worth a ring.
      if (value?.signature && value.err == null) {
        onEvent(value.signature);
      }
    });

    const reconnect = (why: string): void => {
      if (keepalive) {
        clearInterval(keepalive);
        keepalive = undefined;
      }
      socket.removeAllListeners();
      log(`${why}; reconnecting in ${backoff}ms`);
      setTimeout(connect, backoff);
      backoff = Math.min(backoff * 2, RECONNECT_MAX_MS);
    };

    socket.on("close", () => reconnect("socket closed"));
    socket.on("error", (error: Error) => {
      reconnect(`socket error: ${error.message}`);
      socket.terminate();
    });
  };

  connect();
}

void main();
