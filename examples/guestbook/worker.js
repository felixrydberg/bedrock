// The page in public/ is served first; requests for any other path come here.
export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname !== "/api/messages") return new Response("not found\n", { status: 404 });
    await env.DB.prepare("CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY, text TEXT NOT NULL)").run();
    if (request.method === "POST") {
      const text = (await request.text()).trim().slice(0, 200);
      if (!text) return new Response("empty message\n", { status: 400 });
      await env.DB.prepare("INSERT INTO messages (text) VALUES (?)").bind(text).run();
    }
    const { results } = await env.DB.prepare("SELECT id, text FROM messages ORDER BY id DESC LIMIT 50").all();
    return Response.json(results);
  },
};
