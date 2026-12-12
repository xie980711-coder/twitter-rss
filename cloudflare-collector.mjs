// Public, read-only previews of the X accounts listed in this repository.
const LIST = "https://raw.githubusercontent.com/xie980711-coder/twitter-rss/main/users.txt";
let roster;
let refreshAt = 0;

async function allowedUsers() {
  if (roster && Date.now() < refreshAt) return roster;
  const response = await fetch(LIST, { redirect: "manual" });
  if (response.status !== 200) throw new Error("Roster unavailable");
  const names = (await response.text()).split(/\r?\n/)
    .map(line => line.trim().split(/\s+/)[0].replace(/^@/, ""))
    .filter(name => /^[A-Za-z0-9_]{1,15}$/.test(name));
  if (!names.length) throw new Error("Empty roster");
  roster = new Set(names);
  refreshAt = Date.now() + 300000;
  return roster;
}

async function readPosts(response, user) {
  const posts = new Map();
  const articles = [];
  const parser = new HTMLRewriter()
    .on("article", {
      element(element) {
        const post = { link: null, text: "", body: false };
        articles.push(post);
        element.onEndTag(() => {
          articles.pop();
          if (!post.link || post.link[1].toLowerCase() !== user.toLowerCase()) return;
          const text = post.text.trim();
          if (text && text.length <= 4000) posts.set(post.link[2], text);
        });
      },
    })
    .on("article a[href]", {
      element(element) {
        const post = articles.at(-1);
        if (!post || post.link) return;
        post.link = /^\/([A-Za-z0-9_]{1,15})\/status\/([0-9]{15,19})$/.exec(element.getAttribute("href"));
      },
    })
    .on("article .whitespace-pre-wrap", {
      element(element) {
        const post = articles.at(-1);
        if (!post || post.body || post.text) return;
        post.body = true;
        element.onEndTag(() => { post.body = false; });
      },
      text(chunk) {
        const post = articles.at(-1);
        if (post?.body && post.text.length <= 4000) post.text += chunk.text;
      },
    });
  await parser.transform(response).body.pipeTo(new WritableStream());
  return Array.from(posts, ([id, text]) => ({ id, text }));
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const match = /^\/([A-Za-z0-9_]{1,15})\.json$/.exec(url.pathname);
    if (request.method !== "GET" || !match || url.search) {
      return new Response("Not found", { status: 404 });
    }
    const user = match[1];
    try {
      if (!(await allowedUsers()).has(user)) return new Response("Not found", { status: 404 });
      const key = new Request(url.origin + url.pathname);
      const cached = await caches.default.match(key);
      if (cached) return cached;
      const response = await fetch("https://x.com/" + user, { redirect: "manual" });
      if (response.status !== 200) {
        const status = [403, 429].includes(response.status) ? response.status : 502;
        return new Response("Profile unavailable", { status });
      }
      const posts = await readPosts(response, user);
      if (!posts.length) return new Response("No public posts", { status: 502 });
      const result = Response.json({ user, collected_at: new Date().toISOString(), posts }, {
        headers: { "Cache-Control": "public, max-age=600", "X-Content-Type-Options": "nosniff" },
      });
      ctx.waitUntil(caches.default.put(key, result.clone()));
      return result;
    } catch {
      return new Response("Collection failed", { status: 502 });
    }
  },
};
