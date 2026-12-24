// The bedrock shim (#118 / S-10): workerd's main module. It runs the customer's module (`user.js`) for one entrypoint
// call at a time and sends every storage and binding call to the host as an op (see `workerd.rs`). Durable Objects are
// instantiated here, one per class and ID; workerd's own Durable Object storage is unused, so all state lives in the
// host's volume-backed SQLite.
//
// Differences from Cloudflare: `ctx.getWebSockets()` is async and leaves out sockets whose Gateway does not answer;
// a client's WebSocket is only ever accepted with `ctx.acceptWebSocket()`, one per request, by the object whose 101 the
// client gets, as `accept()` would keep the object awake (#267); an attachment holds what a method call can; an event sends when it ends, so
// one that fails, or that sends more than the host allows one event, sends nothing, and a failed WebSocket handler closes
// its socket (#190 / S-23). `ctx.storage.sql.exec` is async; `sql.batch` runs statements in one transaction and
// `transaction()` is refused; a Durable Object's KV values are JSON, not structured clones; stubs call methods
// with plain data only: no functions, streams, stubs, class instances or cycles, and no property reads (#192 / S-25);
// D1 bindings (#119 / S-11) offer `prepare`, `batch` and `exec`, not `withSession` or `dump`; KV bindings
// (#191 / S-24) take no `cacheTtl`. `ASSETS` (#188 / S-21) takes a path too, and answers no `ETag` or `Cache-Control`;
// its body ends with its event, and a `fetch` past what one event may leave unread (64 MiB held by the host) throws.
// Its path is a URL's, as on Cloudflare and in browsers, so `/a/../b` and `/a\b` name `/b` and `/a/b`; the Gateway
// takes a request's path as sent, which differs only for a client that sends such a path unparsed.

import * as user from "./user.js";
import { DurableObject, WorkerEntrypoint } from "cloudflare:workers";
import { createHash } from "node:crypto";
import { AsyncLocalStorage } from "node:async_hooks";
import { Buffer } from "node:buffer";

const objects = new Map();
const ALPHABET = "abcdefghijklmnopqrstuvwxyz234567";
const NULL_BODY = [101, 204, 205, 304];
// Marks a 101 between this shim and its host (`workerd.rs`'s `UPGRADED`), as workerd sends none for a plain request.
const UPGRADED = "bedrock-upgraded";
// The most a response may hold (`kv::MAX_MESSAGE_BYTES`): the host refuses more once it has it all.
const MAX_RESPONSE = 256 << 20;
// The most a KV value may hold (`kv::MAX_VALUE`), which the host checks too.
const MAX_KV_VALUE = 25 << 20;
// The call whose code is running: work an event left behind keeps its own call, so it never acts as a later event.
const current = new AsyncLocalStorage();

// workerd's base classes refuse any context but its own, and the shim hands out its own: a subclass is re-parented onto
// a base that takes it, which still passes `instanceof`.
const BASES = [DurableObject, WorkerEntrypoint].map((real) => {
  function base(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }
  Object.setPrototypeOf(base.prototype, real.prototype);
  return [real, base];
});

WebSocket.prototype.accept = () => {
  throw new Error("accept() is not supported: a Durable Object accepts a WebSocket with ctx.acceptWebSocket()");
};

function construct(Class, ctx, env) {
  for (let c = Class; c; c = Object.getPrototypeOf(c)) {
    for (const [real, base] of BASES) {
      if (Object.getPrototypeOf(c) !== real) continue;
      Object.setPrototypeOf(c, base);
      Object.setPrototypeOf(c.prototype, base.prototype);
    }
  }
  return new Class(ctx, env);
}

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
    const call = { id: meta.id, host: env.HOST, pending: [], effects: [], undo: [], upgrade: meta.upgrade };
    try {
      const response = await current.run(call, () => dispatch(meta, request, env.BEDROCK, call));
      const status = response?.status ?? 204;
      const body = NULL_BODY.includes(status) || !response.body ? null : await bounded(response);
      // The output gate: the response leaves only after every op of this call has finished.
      await settle(call);
      // A blockConcurrencyWhile callback this call started failed: the object is reset, and the event fails.
      if (call.failed) throw call.failed.reason;
      call.ended = true;
      // Accepted, but the client gets another answer: it never becomes a socket.
      if (status !== 101) call.accepted?.drop();
      const accept = status === 101 ? call.accepted?.tags : undefined;
      if (accept || call.effects.length) await op(call, { op: "socket_effects", effects: call.effects, accept });
      const out = new Response(body, { status: status === 101 ? 200 : status, headers: response?.headers });
      out.headers.delete("bedrock-error");
      out.headers.delete(UPGRADED);
      if (status === 101) out.headers.set(UPGRADED, "1");
      return out;
    } catch (error) {
      await settle(call);
      // Its effects are dropped, so its sockets are again as before it.
      call.ended = true;
      for (const undo of call.undo.reverse()) undo();
      call.accepted?.drop();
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
    // A `WorkerEntrypoint` class, or an object of handlers.
    const worker = typeof user.default === "function" ? construct(user.default, ctx, env) : user.default;
    if (meta.queue) return consume(worker, meta.queue, request, env, ctx, call);
    if (!meta.scheduled) return worker.fetch(customerRequest(meta, request), env, ctx);
    const { cron, time: scheduledTime } = meta.scheduled;
    await worker.scheduled({ cron, scheduledTime, type: "scheduled", noRetry() {} }, env, ctx);
    return undefined;
  }
  const key = objectKey(object);
  let o = objects.get(key);
  if (!o) {
    const Class = user[object.class];
    if (typeof Class !== "function") throw new Error(`the bundle exports no class ${object.class}`);
    o = { key, ready: Promise.resolve(), blocking: 0, sockets: new Map() };
    const instance = construct(Class, state(o, object.id), makeEnv(settings, caller));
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
  if (meta.rpc != null) return invoke(o.instance, meta.rpc, await request.text());
  if (meta.alarm != null) {
    await o.instance.alarm?.({ retryCount: 0 });
    return undefined;
  }
  if (meta.socket) return socketEvent(o, meta.socket, await request.arrayBuffer());
  return o.instance.fetch(customerRequest(meta, request));
}

// `SocketEvent.Kind` of `volume.proto`.
const MESSAGE = 1;
const CLOSE = 2;

async function socketEvent(o, { id, kind, text, attachment, tags, code, reason }, data) {
  const ws = socket(o, id, attachment, tags);
  if (kind === MESSAGE) {
    await o.instance.webSocketMessage?.(ws, text ? new TextDecoder("utf-8", { ignoreBOM: true }).decode(data) : data);
    return;
  }
  // The Gateway has dropped it: nothing more can be sent, and closing it again does nothing.
  ws.readyState = WebSocket.CLOSED;
  o.sockets.delete(id);
  if (kind === CLOSE) await o.instance.webSocketClose?.(ws, code, reason, true);
  else await o.instance.webSocketError?.(ws, new Error("the WebSocket was lost"));
}

// The tags of each socket the object holds.
const tagged = new WeakMap();

// `ctx.acceptWebSocket`: `ws` becomes the object's socket for the client of this request, once the event ends with a 101.
function accept(o, call, ws, tags = []) {
  if (!(ws instanceof WebSocket)) throw new TypeError("acceptWebSocket() takes a WebSocket of a WebSocketPair");
  if (!call.upgrade) throw new Error("this request is not a WebSocket upgrade");
  if (call.accepted) throw new Error("this request's WebSocket is already accepted");
  if (tagged.has(ws)) throw new Error("this WebSocket is already accepted");
  // `websockets::tags`, which the host checks too.
  if (!Array.isArray(tags) || tags.length > 10) throw new TypeError("a WebSocket has at most 10 tags");
  tags = [...new Set(tags.map((tag) => String(tag).toWellFormed()))];
  if (tags.some((tag) => tag.length > 256)) throw new TypeError("a tag has at most 256 characters");
  const id = call.upgrade;
  socket(o, id, "", tags, ws);
  call.accepted = {
    ws,
    tags,
    drop() {
      ws.readyState = WebSocket.CLOSED;
      o.sockets.delete(id);
    },
  };
}

// Cloudflare's limit, and `websockets::Limits`' default.
const MAX_ATTACHMENT = 2048;

// The object's socket `id`: one per wake, so it can key a Map. `attachment` is the Gateway's; one set in this wake is
// newer than any that comes with a later event, so a known socket keeps its own. `ws` is the one the object accepted.
function socket(o, id, attachment, tags, accepted) {
  let ws = o.sockets.get(id);
  if (ws) return ws;
  const stage = (effect) => {
    const call = caller();
    if (call.ended) throw new Error("the event has finished");
    call.effects.push([id, effect]);
    const before = [ws.readyState, attachment];
    call.undo.push(() => ([ws.readyState, attachment] = before));
  };
  const own = {
    readyState: WebSocket.OPEN,
    send(message) {
      if (ws.readyState !== WebSocket.OPEN) throw new TypeError("the WebSocket is closed");
      if (message instanceof ArrayBuffer) message = new Uint8Array(message);
      if (ArrayBuffer.isView(message)) {
        stage({ blob: [...new Uint8Array(message.buffer, message.byteOffset, message.byteLength)] });
      } else {
        stage({ text: String(message).toWellFormed() });
      }
    },
    close(code = 1000, reason = "") {
      if (ws.readyState !== WebSocket.OPEN) return;
      // `websockets::close`.
      const valid = (code >= 1000 && code <= 1003) || (code >= 1007 && code <= 1014) || (code >= 3000 && code <= 4999);
      reason = String(reason).toWellFormed();
      if (!Number.isInteger(code) || !valid || Buffer.byteLength(reason) > 123) {
        throw new TypeError("invalid WebSocket close code or reason");
      }
      stage({ close: { code, reason } });
      ws.readyState = WebSocket.CLOSING;
    },
    serializeAttachment(value) {
      const text = encode(value);
      if (Buffer.byteLength(text) > MAX_ATTACHMENT) throw new Error(`an attachment holds at most ${MAX_ATTACHMENT} bytes`);
      if (ws.readyState === WebSocket.OPEN) stage({ attachment: text });
      attachment = text;
    },
    deserializeAttachment() {
      return attachment ? decode(attachment) : null;
    },
  };
  ws = accepted ?? {};
  // Defined, as an assignment would reach workerd's own accessors of a real WebSocket.
  for (const [name, value] of Object.entries(own)) {
    Object.defineProperty(ws, name, { value, writable: true, enumerable: true, configurable: true });
  }
  tagged.set(ws, tags);
  o.sockets.set(id, ws);
  return ws;
}

// One batch for `queue()`; answers one outcome per message. A thrown handler retries every message it did not `ack`.
async function consume(worker, queue, request, env, ctx, call) {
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
  // `waitUntil` work is awaited also when the handler throws, or the `ack` and `retry` it calls would be lost.
  for (const step of [() => worker.queue(batch, env, ctx), () => settle(call)]) {
    try {
      await step();
    } catch (error) {
      failed = true;
      console.error(error?.stack ?? error);
    }
  }
  const otherwise = { ack: !failed, delay_s: null };
  return Response.json(decided.map((outcome) => outcome ?? all ?? otherwise));
}

// Names a stub never calls on an object: the handlers, and what an `await` of a stub would ask for.
const RESERVED = ["constructor", "fetch", "alarm", "webSocketMessage", "webSocketClose", "webSocketError", "dup", "then"];

// The object's side of a stub's method call. A thrown error is the caller's to handle: the event succeeded.
async function invoke(instance, name, args) {
  let out;
  try {
    // As on Cloudflare, only a `DurableObject` has methods to call, and only its class's, not the instance's fields.
    if (!(instance instanceof DurableObject)) {
      throw new TypeError("the object's class does not extend DurableObject, which a method call needs");
    }
    let method;
    for (let p = Object.getPrototypeOf(instance); p && p !== Object.prototype; p = Object.getPrototypeOf(p)) {
      const found = Object.getOwnPropertyDescriptor(p, name);
      if (!found) continue;
      method = found.value;
      break;
    }
    if (RESERVED.includes(name) || typeof method !== "function") {
      throw new TypeError(`the object has no method "${name}"`);
    }
    const given = decode(args);
    if (!Array.isArray(given)) throw new TypeError("not a method call's arguments");
    out = encode({ value: await method.apply(instance, given) });
  } catch (error) {
    out = encode({ error: error instanceof Error ? error : new Error(String(error)) });
  }
  return new Response(out);
}

// Values between a stub and its object (S-25), and socket attachments (S-23). Every value that is not a JSON scalar is
// `[tag, ...]`, objects included, so no key or string of the caller's is ever taken for a tag. Both sides check the
// limits: the other isolate's code can send what it likes.
const MAX_RPC = 32 << 20;
const MAX_DEPTH = 64;
const ERRORS = { Error, EvalError, RangeError, ReferenceError, SyntaxError, TypeError, URIError };
const VIEWS = {
  ArrayBuffer,
  DataView,
  Int8Array,
  Uint8Array,
  Uint8ClampedArray,
  Int16Array,
  Uint16Array,
  Int32Array,
  Uint32Array,
  Float16Array,
  Float32Array,
  Float64Array,
  BigInt64Array,
  BigUint64Array,
};

function refused(what) {
  return new DOMException(what, "DataCloneError");
}

function encode(value) {
  const open = new Set();
  let size = 0;
  const count = (length) => {
    // Before the whole text is built.
    if ((size += length) > MAX_RPC) throw refused("a method call carries at most 32 MiB");
  };
  const walk = (v, depth) => {
    count(8);
    if (v === null || typeof v === "boolean") return v;
    if (typeof v === "string") {
      count(v.length);
      return v;
    }
    if (typeof v === "number") return Number.isFinite(v) && !Object.is(v, -0) ? v : ["n", Object.is(v, -0) ? "-0" : String(v)];
    if (v === undefined) return ["u"];
    if (typeof v === "bigint") return ["i", String(v)];
    if (typeof v !== "object") throw refused(`a ${typeof v} cannot be cloned`);
    if (depth >= MAX_DEPTH) throw refused(`a method call nests at most ${MAX_DEPTH} values`);
    if (open.has(v)) throw refused("a cycle cannot be cloned");
    open.add(v);
    const inner = (x) => walk(x, depth + 1);
    const proto = Object.getPrototypeOf(v);
    let out;
    if (Array.isArray(v)) out = ["a", Array.from(v, inner)];
    else if (proto === Object.prototype || proto === null) out = ["o", Object.entries(v).map(([k, x]) => [inner(k), inner(x)])];
    else if (v instanceof Date) out = ["d", inner(v.getTime())];
    else if (v instanceof Map) out = ["m", Array.from(v, ([k, x]) => [inner(k), inner(x)])];
    else if (v instanceof Set) out = ["s", Array.from(v, inner)];
    else if (v instanceof Error) out = ["e", inner(String(v.name)), inner(String(v.message)), inner(v.stack)];
    else if (v instanceof ArrayBuffer || ArrayBuffer.isView(v)) {
      const bytes = v instanceof ArrayBuffer ? Buffer.from(v) : Buffer.from(v.buffer, v.byteOffset, v.byteLength);
      count((bytes.byteLength * 4) / 3);
      const kind = v instanceof ArrayBuffer ? "ArrayBuffer" : (v[Symbol.toStringTag] ?? "Uint8Array");
      out = ["b", kind, bytes.toString("base64")];
    } else throw refused(`an instance of ${v.constructor?.name} cannot be cloned`);
    open.delete(v);
    return out;
  };
  return JSON.stringify(walk(value, 0));
}

function decode(text) {
  if (text.length > MAX_RPC) throw refused("a method call carries at most 32 MiB");
  const bad = () => new TypeError("not a method call's encoding");
  const walk = (v, depth) => {
    if (v === null || ["boolean", "string", "number"].includes(typeof v)) return v;
    if (!Array.isArray(v)) throw bad();
    if (depth > MAX_DEPTH) throw refused(`a method call nests at most ${MAX_DEPTH} values`);
    const inner = (x) => walk(x, depth + 1);
    const pair = ([k, x]) => [inner(k), inner(x)];
    const [tag, a, b, c] = v;
    switch (tag) {
      case "u":
        return undefined;
      case "n":
        return Number(a);
      case "i":
        return BigInt(a);
      case "a":
        return a.map(inner);
      // `fromEntries` defines each key on the object itself, `__proto__` too.
      case "o":
        return Object.fromEntries(a.map(pair));
      case "d":
        return new Date(inner(a));
      case "m":
        return new Map(a.map(pair));
      case "s":
        return new Set(a.map(inner));
      case "e": {
        const name = inner(a);
        const error = new (Object.hasOwn(ERRORS, name) ? ERRORS[name] : Error)(inner(b));
        error.name = name;
        error.stack = inner(c);
        return error;
      }
      case "b": {
        if (!Object.hasOwn(VIEWS, a)) throw bad();
        // A copy of its own: a `Buffer` is a slice of a shared pool.
        const bytes = new Uint8Array(Buffer.from(b, "base64")).buffer;
        return a === "ArrayBuffer" ? bytes : new VIEWS[a](bytes);
      }
      default:
        throw bad();
    }
  };
  return walk(JSON.parse(text), 0);
}

// One instance per wake of an object (`Target::Object.instance`), dropped when the wake ends.
function objectKey(object) {
  return `${object.class}\n${object.id}\n${object.instance}`;
}

function customerRequest(meta, request) {
  const headers = new Headers(request.headers);
  headers.delete("bedrock-call");
  if (meta.upgrade) headers.set("upgrade", "websocket");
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

// A method call on a stub, sent as `fetch` is.
function rpc(binding, id, method, args, call) {
  const owner = call();
  const sent = (async () => {
    const response = await host(owner, { op: "rpc", binding: binding.name, id, method }, encode(args));
    const reply = decode(await response.text());
    if (reply.error) throw reply.error;
    return reply.value;
  })();
  wait(owner, sent);
  return sent;
}

// Every other name is a method of the object; `then` is none, so a stub can be awaited.
function stub(binding, id, call) {
  const own = {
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
        const response = await host(owner, operation, await request.arrayBuffer());
        if (!response.headers.has(UPGRADED)) return response;
        // The object accepted the client's WebSocket. The pair only stands for it: returning this answer passes it on.
        const answer = new Response(null, { status: 101, webSocket: new WebSocketPair()[0], headers: response.headers });
        answer.headers.delete(UPGRADED);
        return answer;
      })();
      wait(owner, sent);
      return sent;
    },
  };
  return new Proxy(own, {
    get(target, name) {
      if (typeof name !== "string" || name === "then" || name in target) return target[name];
      return (...args) => rpc(binding, id, name, args, call);
    },
  });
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
    acceptWebSocket: (ws, tags) => accept(o, caller(), ws, tags),
    async getWebSockets(tag) {
      const call = caller();
      const found = (await run({ op: "web_sockets" })).map((found) => socket(o, ...found));
      // It joins the roster when this event ends.
      if (call.accepted) found.push(call.accepted.ws);
      return found.filter(
        (ws) => ws.readyState === WebSocket.OPEN && (tag === undefined || tagged.get(ws).includes(String(tag))),
      );
    },
    getTags(ws) {
      const tags = tagged.get(ws);
      if (!tags) throw new Error("this WebSocket was not accepted by a Durable Object");
      return [...tags];
    },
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
