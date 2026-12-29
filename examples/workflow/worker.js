// / starts an order and answers its ID; /?id=ID shows how far it is.
import { WorkflowEntrypoint } from "cloudflare:workers";

export default {
  async fetch(request, env) {
    const id = new URL(request.url).searchParams.get("id");
    if (id) return Response.json(await (await env.ORDERS.get(id)).status());
    const order = await env.ORDERS.create({ params: { price: 20, quantity: 2 } });
    return new Response(`${order.id}\n`);
  },
};

export class Order extends WorkflowEntrypoint {
  async run(event, step) {
    const total = await step.do("add up", async () => event.payload.price * event.payload.quantity);
    await step.sleep("wait for the payment", "5 seconds");
    return await step.do("ship", async () => ({ total, shipped: true }));
  }
}
