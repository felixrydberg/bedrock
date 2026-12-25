// /send?job=NAME queues a job, the consumer stores its result in KV, and / lists the results. A cron trigger queues a
// job named after the time every minute.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/send") {
      const job = url.searchParams.get("job") ?? "unnamed";
      await env.QUEUE.send(job);
      return new Response(`queued ${job}\n`);
    }
    const { keys } = await env.RESULTS.list();
    return Response.json(keys.map(({ name }) => name));
  },
  async queue(batch, env) {
    for (const message of batch.messages) await env.RESULTS.put(message.body, "done");
  },
  async scheduled(event, env) {
    await env.QUEUE.send(`cron ${new Date(event.scheduledTime).toISOString()}`);
  },
};
