export class ChatHub {
  constructor(state, env) {
    this.state = state;
    this.sessions = new Map();
    this.pollQueue = new Map();
    this.lastSeen = new Map();
  }

  enqueuePoll(username, payload) {
    if (!this.pollQueue.has(username)) {
      this.pollQueue.set(username, []);
    }
    const list = this.pollQueue.get(username);
    list.push(payload);
    if (list.length > 30) list.shift();
  }

  getOnlineList() {
    const now = Date.now();
    const active = new Set(this.sessions.keys());
    for (const [user, ts] of this.lastSeen.entries()) {
      if (now - ts < 15000) {
        active.add(user);
      } else {
        this.lastSeen.delete(user);
      }
    }
    return Array.from(active);
  }

  deliverTo(target, payload) {
    const targetWs = this.sessions.get(target);
    if (targetWs) {
      try {
        targetWs.send(JSON.stringify(payload));
        return;
      } catch (e) {}
    }
    this.enqueuePoll(target, payload);
  }

  async fetch(request) {
    const url = new URL(request.url);

    // HTTP Polling Send Endpoint (for Opera Mini / GDL Go 4G)
    if (url.pathname === "/hub/send" && request.method === "POST") {
      const data = await request.json();
      if (data.from) this.lastSeen.set(data.from, Date.now());
      if (data.to) {
        this.deliverTo(data.to, data);
      }
      return new Response(JSON.stringify({ success: true }), {
        headers: { "Content-Type": "application/json" }
      });
    }

    // HTTP Polling Receive Endpoint (for Opera Mini / GDL Go 4G)
    if (url.pathname === "/hub/poll") {
      const user = url.searchParams.get("user");
      if (user) this.lastSeen.set(user, Date.now());
      const msgs = this.pollQueue.get(user) || [];
      this.pollQueue.set(user, []);
      return new Response(JSON.stringify({
        messages: msgs,
        online: this.getOnlineList()
      }), {
        headers: { "Content-Type": "application/json" }
      });
    }

    // Standard WebSocket Upgrade (for Android & KaiOS)
    const user = url.searchParams.get("user");
    if (!user) return new Response("User required", { status: 400 });

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    server.accept();
    this.sessions.set(user, server);
    this.broadcastOnline();

    server.addEventListener("message", (event) => {
      try {
        const data = JSON.parse(event.data);
        data.from = user;
        if (data.to) {
          this.deliverTo(data.to, data);
        }
      } catch (err) {}
    });

    server.addEventListener("close", () => {
      this.sessions.delete(user);
      this.broadcastOnline();
    });

    return new Response(null, { status: 101, webSocket: client });
  }

  broadcastOnline() {
    const users = this.getOnlineList();
    const msg = JSON.stringify({ type: "online_users", users });
    for (const ws of this.sessions.values()) {
      try { ws.send(msg); } catch (e) {}
    }
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const corsHeaders = {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type",
    };

    if (request.method === "OPTIONS") {
      return new Response(null, { headers: corsHeaders });
    }

    if (request.headers.get("Upgrade") === "websocket" || url.pathname === "/api/send" || url.pathname === "/api/poll") {
      const id = env.CHAT_HUB.idFromName("global-hub");
      const hub = env.CHAT_HUB.get(id);
      if (url.pathname === "/api/send") {
        const body = await request.text();
        const res = await hub.fetch(new Request("https://hub/hub/send", { method: "POST", body }));
        return new Response(await res.text(), { headers: { ...corsHeaders, "Content-Type": "application/json" } });
      }
      if (url.pathname === "/api/poll") {
        const user = url.searchParams.get("user") || "";
        const res = await hub.fetch(new Request("https://hub/hub/poll?user=" + encodeURIComponent(user)));
        return new Response(await res.text(), { headers: { ...corsHeaders, "Content-Type": "application/json" } });
      }
      return hub.fetch(request);
    }

    if (url.pathname === "/api/register" && request.method === "POST") {
      try {
        const { username, password, displayName } = await request.json();
        await env.DB.prepare(
          "INSERT INTO users (username, password, display_name) VALUES (?, ?, ?)"
        ).bind(username.trim(), password, displayName || username).run();
        return Response.json({ success: true }, { headers: corsHeaders });
      } catch (e) {
        return Response.json({ success: false, error: "Username already exists!" }, { status: 400, headers: corsHeaders });
      }
    }

    if (url.pathname === "/api/login" && request.method === "POST") {
      const { username, password } = await request.json();
      const user = await env.DB.prepare(
        "SELECT username, display_name FROM users WHERE username = ? AND password = ?"
      ).bind(username.trim(), password).first();

      if (!user) {
        return Response.json({ success: false, error: "Invalid credentials" }, { status: 401, headers: corsHeaders });
      }
      return Response.json({ success: true, user }, { headers: corsHeaders });
    }

    if (url.pathname === "/api/users" && request.method === "GET") {
      const { results } = await env.DB.prepare(
        "SELECT username, display_name FROM users ORDER BY display_name ASC"
      ).all();
      return Response.json({ users: results }, { headers: corsHeaders });
    }

    return new Response("AirCall Worker Running", { headers: corsHeaders });
  }
};
