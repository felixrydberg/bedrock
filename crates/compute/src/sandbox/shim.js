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
// (#191 / S-24) take no `cacheTtl`; for workflows (#122 / S-14), see `Workflow`. `ASSETS` (#188 / S-21) takes a path too, and answers no `ETag` or `Cache-Control`;
// its body ends with its event, and a `fetch` past what one event may leave unread (64 MiB held by the host) throws.
// Its path is a URL's, as on Cloudflare and in browsers, so `/a/../b` and `/a\b` name `/b` and `/a/b`; the Gateway
// takes a request's path as sent, which differs only for a client that sends such a path unparsed.

import * as user from "./user.js";
import { DurableObject, WorkerEntrypoint, WorkflowEntrypoint } from "cloudflare:workers";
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
const BASES = [DurableObject, WorkerEntrypoint, WorkflowEntrypoint].map((real) => {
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

function construct(Class, ...args) {
  for (let c = Class; c; c = Object.getPrototypeOf(c)) {
    for (const [real, base] of BASES) {
      if (Object.getPrototypeOf(c) !== real) continue;
      Object.setPrototypeOf(c, base);
      Object.setPrototypeOf(c.prototype, base.prototype);
    }
  }
  return new Class(...args);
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
      if (status === 101 && !call.accepted && !passed.has(response.webSocket)) {
        throw new TypeError("a 101 answer needs the WebSocket of an object's answer, or one accepted with ctx.acceptWebSocket()");
      }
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
      // Headers for one hop only. workerd drops `connection` itself, so the host cannot see what it names.
      for (const name of out.headers.get("connection")?.match(/[\w!#$%&'*+.^`|~-]+/g) ?? []) out.headers.delete(name);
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
    // Fails the event, whose alarm stays: a rollback then finds the object as it was.
    if (Class.prototype instanceof WorkflowEntrypoint !== object.workflow) {
      throw new Error(`the class ${object.class} is ${object.workflow ? "not " : ""}a workflow`);
    }
    o = { key, ready: Promise.resolve(), blocking: 0, sockets: new Map() };
    const args = [state(o, object.id), makeEnv(settings, caller)];
    const instance =
      object.workflow ? construct(Workflow, ...args, Class) : construct(Class, ...args);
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

// The WebSockets of the objects' 101 answers: a Worker may wrap such an answer, but not replace its socket.
const passed = new WeakSet();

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
    if (effect) call.effects.push([id, effect]);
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
      // On a closed socket only this object sees it, and a failed event still takes it back.
      stage(ws.readyState === WebSocket.OPEN && { attachment: text });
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
    if (binding.workflow) env[binding.name] = workflow(binding, call);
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
        passed.add(answer.webSocket);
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

// A workflow binding: each instance is an object whose name is the instance's ID. Its host answers these calls itself, also
// while a step runs (`workflow.rs`).
function workflow(binding, call) {
  const objects = namespace({ ...binding, durable_object: binding.workflow }, call);
  // In whole milliseconds, which is all the host takes.
  const kept = (retention) => {
    const ms = (time) => (time === undefined ? undefined : Math.round(duration(time, MAX_RETENTION)));
    return { success_retention_ms: ms(retention?.successRetention), error_retention_ms: ms(retention?.errorRetention) };
  };
  const instance = (id) => {
    if (typeof id !== "string" || !/^\w[\w-]{0,99}$/.test(id)) {
      throw new TypeError("a workflow instance ID is 1 to 100 letters, digits, `_` or `-`, and does not start with `-`");
    }
    const send = (request) => {
      const owner = call();
      const sent = (async () => {
        const operation = { op: "rpc", binding: binding.name, id: String(objects.idFromName(id)), method: "workflow" };
        const reply = await (await host(owner, operation, JSON.stringify(request))).json();
        if (reply.refused) throw Object.assign(new Error(reply.refused.message), { refused: reply.refused.code });
        return reply.status;
      })();
      wait(owner, sent);
      return sent;
    };
    const handle = {
      id,
      async status() {
        const { status, output, error } = await send({ call: "status" });
        const { name, message } = error === null ? {} : decode(error);
        return { status, ...(error !== null && { error: { name, message } }), ...(output !== null && { output: decode(output) }) };
      },
      async sendEvent({ type, payload }) {
        await send({ call: "send_event", type: String(type), payload: encode(payload) });
      },
      async pause() {
        await send({ call: "pause" });
      },
      async resume() {
        await send({ call: "resume" });
      },
      async terminate(options) {
        if (options?.rollback) throw new Error("terminate({ rollback }) is not supported");
        await send({ call: "terminate" });
      },
      async restart(options) {
        if (options?.from) throw new Error("restart({ from }) is not supported");
        await send({ call: "restart" });
      },
    };
    const create = (params, retention) => send({ call: "create", id, params, ...retention });
    return { handle, create };
  };
  return {
    async create({ id = crypto.randomUUID(), params, retention } = {}) {
      const { handle, create } = instance(id);
      await create(encode(params), kept(retention));
      return handle;
    },
    async createBatch(batched) {
      // The deprecated form answers only the instances it created, and nothing of a taken ID or parameters it cannot store.
      if (Array.isArray(batched)) {
        const { created, errors } = await this.createBatch({ instances: batched });
        const failed = errors.find(({ code }) => code === 10001);
        if (failed) throw new Error(failed.message);
        return created;
      }
      const { instances, count, params } = batched ?? {};
      if ((instances === undefined) === (count === undefined)) throw new TypeError("createBatch() takes either `instances` or `count`");
      const entries = instances ?? (Number.isInteger(count) && count <= 100 ? Array(Math.max(count, 0)).fill({ params }) : []);
      if (!Array.isArray(entries) || entries.length < 1 || entries.length > 100) throw new TypeError("createBatch() creates 1 to 100 instances");
      // Every ID is checked before any instance is created.
      const batch = entries.map(({ id = crypto.randomUUID(), params, retention }) => ({ ...instance(id), id, params, retention }));
      const seen = new Set();
      const errors = [];
      const made = await Promise.all(
        batch.map(async ({ id, params, retention, handle, create }, index) => {
          const failed = (code, message) => void errors.push({ index, id, code, message });
          if (seen.has(id)) return failed(10415, `the batch has the workflow instance ${id} already`);
          seen.add(id);
          let encoded, times;
          try {
            encoded = encode(params);
            times = kept(retention);
          } catch (error) {
            return failed(10002, error.message);
          }
          try {
            await create(encoded, times);
            return handle;
          } catch (error) {
            return failed({ exists: 10405, invalid: 10002 }[error.refused] ?? 10001, error.message);
          }
        }),
      );
      return { created: made.filter(Boolean), errors: errors.sort((a, b) => a.index - b.index) };
    },
    async get(id) {
      const { handle } = instance(String(id));
      await handle.status();
      return handle;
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

// Workflows (#122 / S-14). One object per instance runs the customer's `run()` inside its alarm events. Each event runs it
// from the top: a recorded step answers from its row, and one without a result runs. A step's result is committed
// before `run()` continues, so it never runs again; a step stopped before that runs again, as on Cloudflare.
//
// Every commit is one of `workflow.rs`, which writes rows and alarm together and refuses the engine once the instance is
// paused, ended or restarted: the event then ends without starting another step. Code outside steps runs again on every
// replay, so it must be deterministic. An instance goes on with
// its Worker's newest deployment, which finds a recorded step by its name and how often `run()` used that name before. A
// renamed step is a new one and runs; the record of a step no longer in the code is ignored. Steps that run side by side
// need names of their own: which of two with the same name comes first may differ in a replay.
//
// Not supported yet: a step inside a step, rollbacks and `restart({ from })`.
// A step's `timeout` is at most 14 minutes, and a step its host's death stops has used an attempt. The function of a step
// that timed out is not stopped, as on Cloudflare: it may still act while the event runs. An event for a wait beside a
// running step reaches it once that step has ended, as the end of a sleep does.
const MAX_STEPS = 1024;
const MAX_STEP_VALUE = 1 << 20;
const MAX_SLEEP = 5 * 365 * 86400_000;
// The host also refuses less than a minute.
const MAX_RETENTION = 30 * 86400_000;
// An event starts no further step later than this, so that calls get their turn and a step has nearly the 15 minutes of an alarm.
const EVENT_MS = 10_000;
const MAX_STEP_MS = 14 * 60_000;
const UNITS = { second: 1000, minute: 60_000, hour: 3600_000, day: 86400_000, week: 604800_000, month: 2592000_000, year: 31536000_000 };
const NEVER = new Promise(() => {});
// Set while a step's function runs.
const inStep = new AsyncLocalStorage();

function duration(value, max) {
  const [, count, unit] = /^(\d+(?:\.\d+)?) (\w+?)s?$/.exec(value) ?? [];
  const ms = typeof value === "number" ? value : Object.hasOwn(UNITS, unit) ? count * UNITS[unit] : NaN;
  if (!(ms >= 0 && ms <= max)) throw new TypeError(`invalid duration ${value}: at most ${max} ms`);
  return ms;
}

function recorded(value) {
  const text = encode(value);
  if (text.length > MAX_STEP_VALUE) throw new RangeError("a workflow's parameters and results hold at most 1 MiB each");
  return text;
}

function failure(error) {
  const { name, message, stack } = error instanceof Error ? error : new Error(String(error));
  const plain = Object.assign(new Error(String(message).slice(0, 4096)), { name: String(name).slice(0, 4096) });
  plain.stack = String(stack).slice(0, 4096);
  return encode(plain);
}

const engine = (step) => op(caller(), { op: "workflow", ...step });

class Workflow extends DurableObject {
  #Class;
  constructor(ctx, env, Class) {
    super(ctx, env);
    this.#Class = Class;
  }

  async alarm() {
    const instance = await engine({ do: "begin" });
    if (!instance) return;
    const steps = new Steps(instance.steps);
    const ctx = { waitUntil: (p) => this.ctx.waitUntil(p), passThroughOnException() {} };
    const event = { payload: decode(instance.params), timestamp: new Date(instance.created), instanceId: instance.id };
    const ran = (async () => {
      const entrypoint = construct(this.#Class, ctx, this.env);
      return { do: "finish", output: recorded(await entrypoint.run(event, steps.api)) };
    })().catch((error) => ({ do: "finish", error: failure(error) }));
    // Rejects when storage failed: the event fails, and its alarm runs it again.
    const last = await Promise.race([ran, steps.suspended]).finally(() => {
      steps.closed = true;
    });
    await engine(last);
  }
}

// The steps of one event's `run()`. The event ends once no step runs and one waits. If another step finished meanwhile,
// `run()` may be going on without the one that waits, as after a `Promise.race`, so the event then stays open until
// `#until` for work outside steps.
// ponytail: such work that takes longer, or that no finished step precedes, starts again once the waiting step is due.
class Steps {
  #rows;
  // The event types of its waits that found none.
  #types = new Set();
  #used = new Map();
  #running = 0;
  #started = false;
  #finished = 0;
  #beside = false;
  #wake = Infinity;
  #until = Date.now() + EVENT_MS;
  #suspend;
  #fail;
  closed = false;

  constructor(rows) {
    this.#rows = new Map(rows.map((row) => [row.key, row]));
    this.suspended = new Promise((resolve, reject) => {
      this.#suspend = resolve;
      this.#fail = reject;
    });
    this.suspended.catch(() => {});
    this.api = {
      do: (name, config, fn) => this.#track("do", name, (key) => this.#do(key, ...(fn ? [config, fn] : [{}, config]))),
      sleep: (name, time) => this.#track("sleep", name, (key) => this.#sleep(key, () => Date.now() + duration(time, MAX_SLEEP))),
      sleepUntil: (name, time) =>
        this.#track("sleep", name, (key) =>
          this.#sleep(key, () => {
            const left = Number(time) - Date.now();
            if (!(left >= 0 && left <= MAX_SLEEP)) throw new RangeError(`cannot sleep until ${time}`);
            return Number(time);
          }),
        ),
      waitForEvent: (name, options) => this.#track("waitForEvent", name, (key) => this.#event(key, name, options)),
    };
  }

  // `run` gives the step's outcome as a function, or nothing when the step waits for a later event.
  async #track(kind, name, run) {
    if (this.closed) return NEVER;
    // A replay skips a recorded step's function, so the names used in it would be counted differently.
    if (inStep.getStore()) throw Object.assign(new Error("a step cannot start another step"), { name: "NonRetryableError" });
    if (typeof name !== "string" || name.length > 256) throw new TypeError("a step's name is a string of at most 256 characters");
    const label = `${kind}:${name}`;
    const count = (this.#used.get(label) ?? 0) + 1;
    this.#used.set(label, count);
    this.#running++;
    const finished = this.#finished;
    let outcome;
    try {
      outcome = await run(`${label}:${count}`);
    } finally {
      this.#running--;
      if (outcome) this.#finished++;
      // One step waits, and another finished since it started.
      if (this.#wake !== Infinity && this.#finished !== finished) this.#beside = true;
      // After the code that waits for this step has had its turn, and perhaps started another.
      setTimeout(() => this.#rest());
    }
    return outcome ? outcome() : NEVER;
  }

  #wait(until) {
    this.#wake = Math.min(this.#wake, until);
  }

  #rest() {
    if (this.#running > 0 || this.#wake === Infinity) return;
    const left = Math.min(this.#until, this.#wake) - Date.now();
    if (this.#beside && left > 0) setTimeout(() => this.#rest(), left);
    else this.#suspend({ do: "wait", wake: this.#wake, types: [...this.#types] });
  }

  // Refused, as the instance was paused, ended or restarted: the event ends once the other running steps have.
  #refused() {
    this.#wait(Date.now());
  }

  // Never answers the step when storage fails: that ends the event, not the step.
  async #commit(step, row) {
    if (this.closed) return NEVER;
    if (!this.#rows.has(step.key) && this.#rows.size >= MAX_STEPS) throw new RangeError(`a workflow has at most ${MAX_STEPS} steps`);
    // Before the write, so that steps side by side count each other. A failed write ends the event.
    this.#rows.set(step.key, row);
    try {
      return await engine(step);
    } catch (error) {
      this.#fail(error);
      return NEVER;
    }
  }

  async #output(key, row) {
    const output = row.output ?? (await engine({ do: "output", key }));
    if (output === null) return this.#refused();
    return () => decode(output);
  }

  async #sleep(key, until) {
    let row = this.#rows.get(key);
    if (!row) {
      row = { attempts: 0, wake: Math.ceil(until()) };
      if (!(await this.#commit({ do: "start", key, ...row }, row))) return this.#refused();
    }
    if (row.wake <= Date.now()) return () => undefined;
    this.#wait(row.wake);
  }

  async #event(key, name, { type, timeout = "24 hours" } = {}) {
    if (typeof type !== "string" || !/^[\w-]{1,100}$/.test(type)) throw new TypeError("an event's type is 1 to 100 letters, digits, `_` or `-`");
    const ms = duration(timeout, MAX_SLEEP);
    if (ms < 1000) throw new TypeError(`invalid timeout ${timeout}: at least 1 second`);
    const row = this.#rows.get(key);
    if (row?.done) return this.#output(key, row);
    const fails = (error) => () => {
      throw decode(error);
    };
    if (row?.error) return fails(row.error);
    const wake = row?.wake ?? Math.ceil(Date.now() + ms);
    const late = `no event of type ${type} came for the step ${name} within its timeout`;
    const taken = await this.#commit({ do: "take", key, type, wake, late }, { attempts: 0, wake });
    if (!taken) return this.#refused();
    if (taken.error) return fails(taken.error);
    if (taken.output) return () => decode(taken.output);
    this.#types.add(type);
    this.#wait(wake);
  }

  async #do(key, config, fn) {
    const { limit = 5, delay = 10_000, backoff = "exponential" } = config.retries ?? {};
    const timeout = duration(config.timeout ?? "10 minutes", MAX_STEP_MS);
    const first = duration(delay, MAX_SLEEP);
    const grow = { constant: () => 1, linear: (n) => n, exponential: (n) => 2 ** (n - 1) }[backoff];
    if (!(Number.isInteger(limit) && limit >= 0 && limit <= 10_000)) throw new TypeError(`invalid retry limit ${limit}`);
    if (!grow || typeof fn !== "function") throw new TypeError("step.do takes a name, an optional configuration and a function");
    const row = this.#rows.get(key);
    if (row?.done) return this.#output(key, row);
    // Out of attempts, or its last one was stopped before it recorded anything.
    if (row && (row.wake === null || row.attempts > limit)) {
      const error = row.error === null ? new Error("the step was stopped in its last attempt") : decode(row.error);
      return () => {
        throw error;
      };
    }
    const now = Date.now();
    // The first one always starts: `run()` may need longer than that to reach it, in every event.
    if (row?.wake > now || (this.#started && now >= this.#until)) return this.#wait(Math.max(row?.wake ?? now, now));
    this.#started = true;
    const attempt = (row?.attempts ?? 0) + 1;
    // Finite, as no delay times infinity is not a number.
    const retry = () => Math.ceil(Date.now() + Math.min(first * Math.min(grow(attempt), MAX_SLEEP), MAX_SLEEP));
    // Before it runs, so a step that ends its process is not retried for ever.
    const started = { attempts: attempt, wake: retry(), error: row?.error ?? null };
    if (!(await this.#commit({ do: "start", key, ...started }, started))) return this.#refused();
    let timer;
    try {
      const late = new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error(`the step ran past its timeout of ${timeout} ms`)), timeout);
      });
      const resolved = { retries: { limit, delay, backoff }, timeout: config.timeout ?? "10 minutes" };
      const value = await Promise.race([(async () => inStep.run(true, fn, { attempt, config: resolved }))(), late]);
      const output = recorded(value);
      const done = { attempts: attempt, wake: null, output };
      if (!(await this.#commit({ do: "record", key, ...done }, { ...done, done: true }))) return this.#refused();
      return () => decode(output);
    } catch (error) {
      const last = attempt > limit || error?.name === "NonRetryableError";
      const wake = last ? null : retry();
      const failed = failure(error);
      const ended = { attempts: attempt, wake, error: failed };
      if (!(await this.#commit({ do: "record", key, ...ended }, ended))) return this.#refused();
      if (last) {
        // As a replay throws it, so that `run()` takes the same branch.
        return () => {
          throw decode(failed);
        };
      }
      this.#wait(wake);
    } finally {
      clearTimeout(timer);
    }
  }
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
