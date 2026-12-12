const corsHeaders = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type"
};

export default {
  async fetch(request, env) {
    if (request.method === "OPTIONS") {
      return new Response(null, { headers: corsHeaders });
    }

    const url = new URL(request.url);

    if (request.headers.get("Upgrade") === "websocket") {
      const id = env.HUB.idFromName("global");
      const hub = env.HUB.get(id);
      return hub.fetch(request);
    }

    if (url.pathname === "/api/register" && request.method === "POST") {
      const { username, password, displayName } = await request.json();
      try {
        await env.DB.prepare(
          "INSERT INTO users (username, password, display_name) VALUES (?, ?, ?)"
        )
          .bind(username.toLowerCase().trim(), password, displayName || username)
          .run();
        return Response.json({ success: true }, { headers: corsHeaders });
      } catch (e) {
        return Response.json(
          { success: false, error: "Username already exists or DB error!" },
          { headers: corsHeaders }
        );
      }
    }

    if (url.pathname === "/api/login" && request.method === "POST") {
      const { username, password } = await request.json();
      const user = await env.DB.prepare(
        "SELECT username, display_name FROM users WHERE username = ? AND password = ?"
      )
        .bind(username.toLowerCase().trim(), password)
        .first();
      if (user) {
        return Response.json({ success: true, user }, { headers: corsHeaders });
      }
      return Response.json(
        { success: false, error: "Invalid username or password!" },
        { headers: corsHeaders }
      );
    }

    if (url.pathname === "/api/users") {
      const { results } = await env.DB.prepare(
        "SELECT username, display_name FROM users"
      ).all();
      return Response.json({ users: results || [] }, { headers: corsHeaders });
    }

    return new Response("PulseChat Server Running", { headers: corsHeaders });
  }
};

export class ChatHub {
  constructor(state, env) {
    this.state = state;
    this.clients = new Map();
  }

  async fetch(request) {
    const url = new URL(request.url);
    const username = url.searchParams.get("user");
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    server.accept();
    if (username) {
      this.clients.set(username, server);
      this.broadcastOnlineList();
    }

    server.addEventListener("message", (event) => {
      try {
        const data = JSON.parse(event.data);
        data.from = username;
        const targetWs = this.clients.get(data.to);
        if (targetWs && targetWs.readyState === 1) {
          targetWs.send(JSON.stringify(data));
        } else if (data.type === "offer") {
          server.send(JSON.stringify({ type: "hangup" }));
        }
      } catch (e) {}
    });

    server.addEventListener("close", () => {
      if (username) {
        this.clients.delete(username);
        this.broadcastOnlineList();
      }
    });

    return new Response(null, { status: 101, webSocket: client });
  }

  broadcastOnlineList() {
    const onlineUsers = Array.from(this.clients.keys());
    const msg = JSON.stringify({ type: "online_users", users: onlineUsers });
    for (const ws of this.clients.values()) {
      if (ws.readyState === 1) ws.send(msg);
    }
  }
      }
