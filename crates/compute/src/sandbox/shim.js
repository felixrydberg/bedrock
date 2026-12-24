// The bedrock shim (#118 / S-10): workerd's main module. It runs the customer's module (`user.js`) for one entrypoint
// call at a time and sends every storage and binding call to the host as an op (see `workerd.rs`). Durable Objects are
// instantiated here, one per class and ID; workerd's own Durable Object storage is unused, so all state lives in the
// host's volume-backed SQLite.
//
// Differences from Cloudflare: `ctx.storage.sql.exec` is async; `sql.batch` runs statements in one transaction and
// `transaction()` is refused; a Durable Object's KV values are JSON, not structured clones; stubs offer `fetch`, not JS
// RPC; D1 bindings (#119 / S-11) offer `prepare`, `batch` and `exec`, not `withSession` or `dump`; KV bindings
// (#191 / S-24) take no `cacheTtl`. `ASSETS` (#188 / S-21) takes a path too, and answers no `ETag` or `Cache-Control`;
// its body ends with its event, and a `fetch` past what one event may leave unread (64 MiB held by the host) throws.
// Its path is a URL's, as on Cloudflare and in browsers, so `/a/../b` and `/a\b` name `/b` and `/a/b`; the Gateway
// takes a request's path as sent, which differs only for a client that sends such a path unparsed.

import * as user from "./user.js";
import { createHash } from "node:crypto";
import { AsyncLocalStorage } from "node:async_hooks";

const objects = new Map();
const ALPHABET = "abcdefghijklmnopqrstuvwxyz234567";
const NULL_BODY = [101, 204, 205, 304];
// The most a response may hold (`kv::MAX_MESSAGE_BYTES`): the host refuses more once it has it all.
const MAX_RESPONSE = 256 << 20;
// The most a KV value may hold (`kv::MAX_VALUE`), which the host checks too.
const MAX_KV_VALUE = 25 << 20;
// The call whose code is running: work an event left behind keeps its own call, so it never acts as a later event.
const current = new AsyncLocalStorage();

function caller() {
  const call = current.getStore();
  if (!call) throw new Error("the event has finished");
  return call;
}

export default {
  async fetch(request, env) {
    const meta = JSON.parse(request.headers.get("bedrock-call"));
    // The host's watchdog: answering says the isolate is not stalled.
    if (meta.ping) return new Response();
    if (meta.release) {
      objects.delete(objectKey(meta.target.object));
      return new Response(null, { status: 204 });
    }
    const call = { id: meta.id, host: env.HOST, pending: [] };
    try {
      const response = await current.run(call, () => dispatch(meta, request, env.BEDROCK, call));
      const status = response?.status ?? 204;
      const body = NULL_BODY.includes(status) || !response.body ? null : await bounded(response);
      // The output gate: the response leaves only after every op of this call has finished.
      await settle(call);
      // A blockConcurrencyWhile callback this call started failed: the object is reset, and the event fails.
      if (call.failed) throw call.failed.reason;
      const out = new Response(body, { status, headers: response?.headers });
      out.headers.delete("bedrock-error");
      return out;
    } catch (error) {
      await settle(call);
      return new Response(String(error?.stack ?? error), { status: 500, headers: { "bedrock-error": "1" } });
    }
  },
};

// The body of `response`, which `what` names, refused once it is over `limit`, before it is all held here. Only its bytes
// count: a re-wrapped asset has no `content-length`, and code may put an asset's headers on another body.
async function bounded(response, limit = MAX_RESPONSE, what = "the response") {
  if (response.bodyUsed) throw new TypeError(`${what}'s body has already been used`);
  const pieces = [];
  let size = 0;
  for await (const piece of response.body) {
    if (!(piece instanceof ArrayBuffer || ArrayBuffer.isView(piece))) {
      throw new TypeError(`${what}'s body must be made of bytes`);
    }
    size += piece.byteLength;
    if (size > limit) throw new Error(`${what} exceeds the ${limit >> 20} MiB size limit`);
    pieces.push(piece);
  }
  return new Blob(pieces);
}

async function dispatch(meta, request, settings, call) {
  const object = meta.target.object;
  if (!object) {
    const ctx = { waitUntil: (p) => wait(call, p), passThroughOnException() {} };
    const env = makeEnv(settings, () => call);
    if (meta.queue) return consume(meta.queue, request, env, ctx, call);
    if (!meta.scheduled) return user.default.fetch(customerRequest(meta, request), env, ctx);
    const { cron, time: scheduledTime } = meta.scheduled;
    await user.default.scheduled({ cron, scheduledTime, type: "scheduled", noRetry() {} }, env, ctx);
    return undefined;
  }
  const key = objectKey(object);
  let o = objects.get(key);
  if (!o) {
    const Class = user[object.class];
    if (typeof Class !== "function") throw new Error(`the bundle exports no class ${object.class}`);
    o = { key, ready: Promise.resolve(), blocking: 0 };
    const instance = new Class(state(o, object.id), makeEnv(settings, caller));
    o.instance = instance;
    objects.set(key, o);
  }
  // Handlers wait for the initialization `blockConcurrencyWhile` started. If it failed, the next event constructs the
  // object again.
  try {
    // Initialization may chain more work while it runs.
    let ready;
    do {
      ready = o.ready;
      await ready;
    } while (ready !== o.ready);
  } catch (error) {
    if (objects.get(key) === o) objects.delete(key);
    throw error;
  }
  if (meta.alarm != null) {
    await o.instance.alarm?.({ retryCount: 0 });
    return undefined;
  }
  return o.instance.fetch(customerRequest(meta, request));
}

// One batch for `queue()`; answers one outcome per message. A thrown handler retries every message it did not `ack`.
async function consume(queue, request, env, ctx, call) {
  const bytes = new Uint8Array(await request.arrayBuffer());
  let at = 0;
  let all;
  const decided = queue.messages.map(() => undefined);
  // Always whole seconds in range: one bad delay must not cost the batch its outcomes.
  const delayOf = (options) =>
    options?.delaySeconds == null ? null : Math.min(Math.max(Math.trunc(options.delaySeconds) || 0, 0), 86400);
  const messages = queue.messages.map((m, i) => {
    const raw = bytes.slice(at, (at += m.len));
    const text = () => new TextDecoder().decode(raw);
    const body = m.type === "bytes" ? raw.buffer : m.type === "text" ? text() : JSON.parse(text());
    return {
      id: m.id,
      timestamp: new Date(m.time),
      attempts: m.attempts,
      body,
      // The first call on a message wins, and one on the message beats `ackAll` or `retryAll`.
      ack() {
        decided[i] ??= { ack: true, delay_s: null };
      },
      retry(options) {
        decided[i] ??= { ack: false, delay_s: delayOf(options) };
      },
    };
  });
  const batch = {
    queue: queue.name,
    messages,
    ackAll() {
      all ??= { ack: true, delay_s: null };
    },
    retryAll(options) {
      all ??= { ack: false, delay_s: delayOf(options) };
    },
  };
  let failed = false;
  try {
    await user.default.queue(batch, env, ctx);
    await settle(call);
  } catch (error) {
    failed = true;
    console.error(error?.stack ?? error);
  }
  const otherwise = { ack: !failed, delay_s: null };
  return Response.json(decided.map((outcome) => outcome ?? all ?? otherwise));
}

// One instance per wake of an object (`Target::Object.instance`), dropped when the wake ends.
function objectKey(object) {
  return `${object.class}\n${object.id}\n${object.instance}`;
}

function customerRequest(meta, request) {
  const headers = new Headers(request.headers);
  headers.delete("bedrock-call");
  const body = ["GET", "HEAD"].includes(request.method) ? undefined : request.body;
  return new Request(meta.url, { method: request.method, headers, body });
}

function wait(call, promise) {
  call.pending.push(Promise.resolve(promise).catch(() => {}));
}

// Each op once: a batch settles, then the ops it started.
async function settle(call) {
  for (let done = 0; done < call.pending.length; ) {
    const batch = call.pending.slice(done);
    done = call.pending.length;
    await Promise.all(batch);
  }
}

// One op to the host; resolves to the host's Response, or throws its error.
function host(call, operation, payload) {
  const body = new Blob([JSON.stringify({ ...operation, call: call.id }), "\n", payload ?? ""]);
  const reply = call.host.fetch("http://host/", { method: "POST", body }).then(async (response) => {
    if (response.headers.has("bedrock-error")) throw new Error(await response.text());
    return response;
  });
  wait(call, reply);
  return reply;
}

async function op(call, operation) {
  return (await host(call, operation)).json();
}

function makeEnv(settings, call) {
  const env = { ...settings.vars };
  for (const binding of settings.bindings) {
    if (binding.durable_object) env[binding.name] = namespace(binding, call);
    if (binding.d1) env[binding.name] = database(binding, call);
    if (binding.kv) env[binding.name] = kvNamespace(binding, call);
    if (binding.queue) env[binding.name] = producer(binding, call);
    if (binding.assets) env[binding.name] = assets(binding, call);
  }
  return env;
}

// A queue binding: `send` and `sendBatch` resolve once the queue has committed the messages.
function producer(binding, call) {
  const encode = (body, options) => {
    const type = options?.contentType ?? "json";
    let bytes;
    if (type === "bytes") {
      bytes = ArrayBuffer.isView(body) ? new Uint8Array(body.buffer, body.byteOffset, body.byteLength) : new Uint8Array(body);
    } else {
      const text = type === "text" ? body : JSON.stringify(body);
      if (typeof text !== "string") throw new TypeError("the message has no serializable body");
      bytes = new TextEncoder().encode(text);
    }
    return { bytes, meta: { len: bytes.byteLength, content_type: type, delay_seconds: options?.delaySeconds ?? null } };
  };
  const send = async (messages) => {
    const op = { op: "queue", binding: binding.name, messages: messages.map((m) => m.meta) };
    await host(call(), op, new Blob(messages.map((m) => m.bytes)));
  };
  return {
    send: async (body, options) => send([encode(body, options)]),
    sendBatch: async (messages, options) =>
      send(Array.from(messages, (m) => encode(m.body, { delaySeconds: options?.delaySeconds, ...m }))),
  };
}

class Id {
  constructor(text, name) {
    this.text = text;
    if (name !== undefined) this.name = name;
  }
  toString() {
    return this.text;
  }
  equals(other) {
    return String(other) === this.text;
  }
}

// `{region}_{base32 of 16 bytes}`, as `ActorId`'s Display writes it.
function encodeId(region, bytes) {
  let out = "";
  let value = 0;
  let bits = 0;
  for (const byte of bytes) {
    value = (value << 8) | byte;
    bits += 8;
    while (bits >= 5) {
      out += ALPHABET[(value >>> (bits - 5)) & 31];
      bits -= 5;
    }
  }
  if (bits > 0) out += ALPHABET[(value << (5 - bits)) & 31];
  return `${region}_${out}`;
}

function namespace(binding, call) {
  return {
    // `ActorId::from_name`: the first 16 bytes of SHA-256(namespace ID ‖ name).
    idFromName(name) {
      const digest = createHash("sha256").update(binding.durable_object).update(name).digest();
      return new Id(encodeId(binding.region, digest.subarray(0, 16)), name);
    },
    newUniqueId() {
      return new Id(encodeId(binding.region, crypto.getRandomValues(new Uint8Array(16))));
    },
    idFromString(text) {
      return new Id(text);
    },
    get(id) {
      return stub(binding, String(id), call);
    },
  };
}

function stub(binding, id, call) {
  return {
    id: new Id(id),
    fetch(input, init) {
      // The call that started the fetch owns it, and its output gate waits for it from the start.
      const owner = call();
      const sent = (async () => {
        const request = new Request(input, init);
        const operation = {
          op: "fetch",
          binding: binding.name,
          id,
          method: request.method,
          url: request.url,
          headers: [...request.headers],
        };
        return host(owner, operation, await request.arrayBuffer());
      })();
      wait(owner, sent);
      return sent;
    },
  };
}

// The deployment's static assets (#188 / S-21): the host resolves the URL's path as the Gateway does.
function assets(binding, call) {
  return {
    fetch(input, init) {
      const owner = call();
      const sent = (async () => {
        const path = typeof input === "string" && input.startsWith("/");
        const request = new Request(path ? `http://assets${input}` : input, init);
        if (!["GET", "HEAD"].includes(request.method)) return new Response("method not allowed", { status: 405 });
        const head = request.method === "HEAD";
        const { pathname } = new URL(request.url);
        const response = await host(owner, { op: "asset", binding: binding.name, path: pathname, head });
        if (!head) return response;
        const reply = new Response(null, response);
        const size = response.headers.get("bedrock-asset-size");
        if (size !== null) reply.headers.set("content-length", size);
        reply.headers.delete("bedrock-asset-size");
        return reply;
      })();
      wait(owner, sent);
      return sent;
    },
  };
}

// A D1 binding (#119 / S-11): each query is one request to the database's actor, in Cloudflare's query API shape.
function database(binding, call) {
  const query = async (path, body) => {
    const response = await host(call(), { op: "d1", binding: binding.name, path }, JSON.stringify(body));
    const envelope = await response.json();
    if (!envelope.success) throw new Error(envelope.errors?.[0]?.message ?? "D1_ERROR: unknown error");
    return envelope.result;
  };
  const result = (r) => ({ results: r.results, success: r.success, meta: r.meta });
  return {
    prepare: (sql) => new D1Statement(query, sql, []),
    async batch(statements) {
      const results = await query("query", { batch: statements.map((s) => ({ sql: s.sql, params: s.params })) });
      return results.map(result);
    },
    async exec(sql) {
      const results = await query("query", { sql });
      return { count: results.length, duration: results.reduce((d, r) => d + (r.meta?.duration ?? 0), 0) };
    },
  };
}

class D1Statement {
  constructor(query, sql, params) {
    this.query = query;
    this.sql = sql;
    this.params = params;
  }
  bind(...values) {
    return new D1Statement(this.query, this.sql, values.map(d1Value));
  }
  async all() {
    const [r] = await this.query("query", { sql: this.sql, params: this.params });
    return { results: r.results, success: r.success, meta: r.meta };
  }
  run() {
    return this.all();
  }
  async first(column) {
    const row = (await this.all()).results[0];
    if (row === undefined) return null;
    if (column === undefined) return row;
    if (!Object.hasOwn(row, column)) throw new Error(`D1_COLUMN_NOTFOUND: Column not found (${column})`);
    return row[column];
  }
  async raw(options) {
    const [r] = await this.query("raw", { sql: this.sql, params: this.params });
    return options?.columnNames ? [r.results.columns, ...r.results.rows] : r.results.rows;
  }
}

// A bound value as D1 takes it: a BLOB is an array of bytes; arrays, objects and undefined are refused.
function d1Value(value) {
  if (value instanceof ArrayBuffer) value = new Uint8Array(value);
  if (ArrayBuffer.isView(value)) return [...new Uint8Array(value.buffer, value.byteOffset, value.byteLength)];
  if (typeof value === "boolean") return value ? 1 : 0;
  if (value === null || typeof value === "string" || (typeof value === "number" && Number.isFinite(value))) {
    return value;
  }
  throw new Error(`D1_TYPE_ERROR: Type '${typeof value}' not supported for value '${value}'`);
}

// A KV option for the op's JSON, which writes NaN and Infinity as null: an absent expiry would keep the value forever.
function kvInteger(name, value) {
  if (value == null) return null;
  if (!Number.isInteger(value)) throw new TypeError(`KV ${name} must be an integer, not ${value}`);
  return value;
}

// A KV binding (#191 / S-24): each key is one op. A get reads the cell's value cache, so it may be 60 s behind a write.
function kvNamespace(binding, call) {
  const op = async (owner, operation, payload) => {
    const response = await host(owner, { op: "kv", binding: binding.name, ...operation }, payload);
    return new Uint8Array(await response.arrayBuffer());
  };
  const run = async (operation) => JSON.parse(new TextDecoder().decode(await op(call(), operation)));
  const read = async (owner, key, type) => {
    const bytes = await op(owner, { kv: "get", key });
    const end = bytes.indexOf(10);
    const head = JSON.parse(new TextDecoder().decode(bytes.subarray(0, end)));
    if (!head.found) return { value: null, metadata: null };
    const value = bytes.slice(end + 1);
    const decoded = {
      text: () => new TextDecoder().decode(value),
      json: () => JSON.parse(new TextDecoder().decode(value)),
      arrayBuffer: () => value.buffer,
      stream: () => new Blob([value]).stream(),
    }[type]();
    return { value: decoded, metadata: head.metadata };
  };
  const get = async (key, options, withMetadata) => {
    const type = (typeof options === "string" ? options : options?.type) ?? "text";
    const many = Array.isArray(key);
    const types = many ? ["text", "json"] : ["text", "json", "arrayBuffer", "stream"];
    if (!types.includes(type)) throw new TypeError(`unknown KV value type ${type}`);
    if (many && key.length > 100) throw new Error("a KV get takes at most 100 keys");
    const owner = call();
    const one = async (k) => {
      const entry = await read(owner, String(k), type);
      return withMetadata ? entry : entry.value;
    };
    if (!many) return one(key);
    return new Map(await Promise.all(key.map(async (k) => [k, await one(k)])));
  };
  return {
    get: (key, options) => get(key, options, false),
    getWithMetadata: (key, options) => get(key, options, true),
    put(key, value, options = {}) {
      // The call that started the put owns it, and its output gate waits for it from the start.
      const owner = call();
      const sent = (async () => {
        const stream = value instanceof ReadableStream;
        if (!(stream || typeof value === "string" || value instanceof ArrayBuffer || ArrayBuffer.isView(value))) {
          throw new TypeError("a KV value is a string, an ArrayBuffer, a view of one or a ReadableStream");
        }
        const operation = {
          kv: "put",
          key: String(key),
          metadata: options.metadata == null ? null : JSON.stringify(options.metadata),
          expiration: kvInteger("expiration", options.expiration),
          expiration_ttl: kvInteger("expirationTtl", options.expirationTtl),
        };
        await op(owner, operation, stream ? await bounded(new Response(value), MAX_KV_VALUE, "the KV value") : value);
      })();
      wait(owner, sent);
      return sent;
    },
    async delete(key) {
      await run({ kv: "delete", key: String(key) });
    },
    async list(options = {}) {
      const page = await run({
        kv: "list",
        prefix: options.prefix ?? "",
        cursor: options.cursor ?? null,
        limit: kvInteger("limit", options.limit),
      });
      return page.list_complete ? { keys: page.keys, list_complete: true } : page;
    },
  };
}

function state(o, id) {
  const run = (operation) => op(caller(), operation);
  const sql = {
    async exec(query, ...params) {
      const [result] = await run({ op: "sql", statements: [{ sql: query, params: params.map(toSql) }] });
      return cursor(result);
    },
    // Statements as `[query, ...params]`, in one transaction.
    async batch(statements) {
      const results = await run({
        op: "sql",
        statements: statements.map(([query, ...params]) => ({ sql: query, params: params.map(toSql) })),
      });
      return results.map(cursor);
    },
  };
  const storage = {
    sql,
    async get(key) {
      const keys = Array.isArray(key) ? key : [key];
      const found = await run({ op: "get", keys });
      if (!Array.isArray(key)) return Object.hasOwn(found, key) ? JSON.parse(found[key]) : undefined;
      return new Map(keys.filter((k) => Object.hasOwn(found, k)).map((k) => [k, JSON.parse(found[k])]));
    },
    async put(key, value) {
      const entries = typeof key === "object" ? key : { [key]: value };
      // Every value is checked before any is written.
      const encoded = Object.fromEntries(
        Object.entries(entries).map(([k, v]) => {
          const json = JSON.stringify(v);
          if (json === undefined) throw new TypeError(`the value of ${k} cannot be stored: it has no JSON form`);
          return [k, json];
        }),
      );
      await run({ op: "put", entries: encoded });
    },
    async delete(key) {
      const deleted = await run({ op: "delete", keys: Array.isArray(key) ? key : [key] });
      return Array.isArray(key) ? deleted : deleted > 0;
    },
    async list(options = {}) {
      const rows = await run({
        op: "list",
        prefix: options.prefix ?? "",
        start: options.start ?? null,
        end: options.end ?? null,
        limit: options.limit ?? null,
        reverse: !!options.reverse,
      });
      return new Map(rows.map(([k, v]) => [k, JSON.parse(v)]));
    },
    async deleteAll() {
      await run({ op: "delete_all" });
    },
    async getAlarm() {
      return run({ op: "get_alarm" });
    },
    async setAlarm(at) {
      const ms = typeof at === "number" ? at : at?.getTime?.();
      // Only deleteAlarm clears the alarm.
      if (!Number.isFinite(ms) || ms < 0) throw new TypeError(`invalid alarm time ${at}`);
      await run({ op: "set_alarm", at: Math.floor(ms) });
    },
    async deleteAlarm() {
      await run({ op: "set_alarm", at: null });
    },
    async transaction() {
      throw new Error("transaction() is not supported; use sql.batch()");
    },
  };
  return {
    id: new Id(id),
    storage,
    blockConcurrencyWhile(fn) {
      const call = caller();
      // A failed callback fails the event that started it and resets the object before that event answers.
      const track = (promise) => {
        promise.catch((error) => {
          // Wrapped, so that any reason fails the event, `undefined` included.
          call.failed ??= { reason: error };
          if (objects.get(o.key) === o) objects.delete(o.key);
        });
        wait(call, promise);
        return promise;
      };
      // `blocking` counts callbacks still running. A call made while any runs comes from inside one, at any depth and
      // even after its outer callback ended: it runs at once, as waiting for its ancestors would never end. Events
      // still wait for it, and so does the output gate of the call that started it.
      const run = async () => {
        o.blocking++;
        try {
          return await fn();
        } finally {
          o.blocking--;
        }
      };
      if (o.blocking > 0) {
        const nested = Promise.resolve().then(run);
        o.ready = o.ready.then(() => nested);
        return track(nested);
      }
      const done = o.ready.then(run);
      o.ready = done;
      return track(done);
    },
    waitUntil: (p) => wait(caller(), p),
  };
}

function cursor(result) {
  const values = result.rows.map((row) => row.map(fromSql));
  const rows = values.map((row) => Object.fromEntries(result.columns.map((c, i) => [c, row[i]])));
  return {
    columnNames: result.columns,
    rowsRead: rows.length,
    rowsWritten: result.rows_written,
    toArray: () => rows,
    one() {
      if (rows.length !== 1) throw new Error(`expected one row, got ${rows.length}`);
      return rows[0];
    },
    raw: () => values[Symbol.iterator](),
    [Symbol.iterator]: () => rows[Symbol.iterator](),
  };
}

function toSql(value) {
  if (value instanceof ArrayBuffer) value = new Uint8Array(value);
  if (ArrayBuffer.isView(value)) {
    return { blob: [...new Uint8Array(value.buffer, value.byteOffset, value.byteLength)] };
  }
  if (typeof value === "boolean") return value ? 1 : 0;
  return value ?? null;
}

function fromSql(value) {
  return value && typeof value === "object" && "blob" in value ? new Uint8Array(value.blob).buffer : value;
}
