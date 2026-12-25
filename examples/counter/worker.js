// Every path has its own Durable Object, which counts its visits.
import { DurableObject } from "cloudflare:workers";

export default {
  async fetch(request, env) {
    const name = new URL(request.url).pathname;
    return env.COUNTER.get(env.COUNTER.idFromName(name)).fetch(request);
  },
};

export class Counter extends DurableObject {
  async fetch() {
    const visits = ((await this.ctx.storage.get("visits")) ?? 0) + 1;
    await this.ctx.storage.put("visits", visits);
    return new Response(`visit ${visits}\n`);
  }
}
