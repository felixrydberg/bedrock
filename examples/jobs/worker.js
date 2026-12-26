// /send?job=NAME queues a job, the consumer stores its result in KV, and / lists the results. A cron trigger queues a
// job named after the time every minute.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/send") {
      const job = url.searchParams.get("job") ?? "unnamed";
      // The consumer could not store the result: these are no KV keys.
      if (["", ".", ".."].includes(job) || new TextEncoder().encode(job).length > 512) {
        return new Response("a job's name is 1 to 512 bytes, and not . or ..\n", { status: 400 });
      }
      await env.QUEUE.send(job);
      return new Response(`queued ${job}\n`);
    }
    const names = [];
    let page = { cursor: undefined };
    do {
      page = await env.RESULTS.list({ cursor: page.cursor });
      names.push(...page.keys.map(({ name }) => name));
    } while (!page.list_complete);
    return Response.json(names);
  },
  async queue(batch, env) {
    for (const message of batch.messages) await env.RESULTS.put(message.body, "done");
  },
  async scheduled(event, env) {
    await env.QUEUE.send(`cron ${new Date(event.scheduledTime).toISOString()}`);
  },
};
