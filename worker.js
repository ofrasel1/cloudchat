export class ChatHub {
  constructor(state, env) {
    this.state = state;
    this.sessions = new Map();
  }

  async fetch(request) {
    const url = new URL(request.url);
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
          const targetWs = this.sessions.get(data.to);
          if (targetWs) {
            targetWs.send(JSON.stringify(data));
          }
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
    const users = Array.from(this.sessions.keys());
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

    try {
      // 1. WebSocket connection
      if (request.headers.get("Upgrade") === "websocket") {
        const hubBinding = env.CHAT_HUB || env.ChatHub || env.HUB;
        if (!hubBinding) {
          return new Response("WebSocket binding missing", { status: 500, headers: corsHeaders });
        }
        const id = hubBinding.idFromName("global-hub");
        return hubBinding.get(id).fetch(request);
      }

      // 2. Send Signal / Chat / File & Save Last 10 Chat Messages
      if (url.pathname === "/api/send" && request.method === "POST") {
        const data = await request.json();
        await env.DB.prepare(
          "CREATE TABLE IF NOT EXISTS poll_msgs (id INTEGER PRIMARY KEY AUTOINCREMENT, to_user TEXT, payload TEXT, created_at INTEGER)"
        ).run();

        if (data.to) {
          await env.DB.prepare(
            "INSERT INTO poll_msgs (to_user, payload, created_at) VALUES (?, ?, ?)"
          ).bind(data.to, JSON.stringify(data), Date.now()).run();
        }

        // Save temporary chat/file history (Auto-pruned to last 10 messages per conversation)
        if ((data.type === "chat" || data.type === "file") && data.from && data.to) {
          await env.DB.prepare(
            "CREATE TABLE IF NOT EXISTS chat_history (id INTEGER PRIMARY KEY AUTOINCREMENT, pair_key TEXT, from_user TEXT, to_user TEXT, payload TEXT, created_at INTEGER)"
          ).run();

          const pairKey = [data.from, data.to].sort().join(":");
          await env.DB.prepare(
            "INSERT INTO chat_history (pair_key, from_user, to_user, payload, created_at) VALUES (?, ?, ?, ?, ?)"
          ).bind(pairKey, data.from, data.to, JSON.stringify(data), Date.now()).run();

          // Delete older messages beyond the latest 10 for this pair
          await env.DB.prepare(
            "DELETE FROM chat_history WHERE pair_key = ? AND id NOT IN (SELECT id FROM chat_history WHERE pair_key = ? ORDER BY id DESC LIMIT 10)"
          ).bind(pairKey, pairKey).run();
        }

        return Response.json({ success: true }, { headers: corsHeaders });
      }

      // 3. Fetch Last 10 Temporary Messages for a Conversation
      if (url.pathname === "/api/history" && request.method === "GET") {
        const u1 = (url.searchParams.get("u1") || "").trim();
        const u2 = (url.searchParams.get("u2") || "").trim();
        if (!u1 || !u2) {
          return Response.json({ messages: [] }, { headers: corsHeaders });
        }

        await env.DB.prepare(
          "CREATE TABLE IF NOT EXISTS chat_history (id INTEGER PRIMARY KEY AUTOINCREMENT, pair_key TEXT, from_user TEXT, to_user TEXT, payload TEXT, created_at INTEGER)"
        ).run();

        const pairKey = [u1, u2].sort().join(":");
        const { results } = await env.DB.prepare(
          "SELECT payload FROM chat_history WHERE pair_key = ? ORDER BY id ASC LIMIT 10"
        ).bind(pairKey).all();

        const msgs = [];
        for (const row of (results || [])) {
          try { msgs.push(JSON.parse(row.payload)); } catch (e) {}
        }
        return Response.json({ messages: msgs }, { headers: corsHeaders });
      }

      // 4. HTTP Polling Receive
      if (url.pathname === "/api/poll") {
        const user = (url.searchParams.get("user") || "").trim();
        await env.DB.prepare(
          "CREATE TABLE IF NOT EXISTS poll_msgs (id INTEGER PRIMARY KEY AUTOINCREMENT, to_user TEXT, payload TEXT, created_at INTEGER)"
        ).run();
        await env.DB.prepare(
          "CREATE TABLE IF NOT EXISTS active_users (username TEXT PRIMARY KEY, last_seen INTEGER)"
        ).run();

        const now = Date.now();
        if (user) {
          await env.DB.prepare(
            "INSERT OR REPLACE INTO active_users (username, last_seen) VALUES (?, ?)"
          ).bind(user, now).run();
        }

        const { results } = await env.DB.prepare(
          "SELECT id, payload FROM poll_msgs WHERE to_user = ? ORDER BY id ASC LIMIT 30"
        ).bind(user).all();

        const msgs = [];
        if (results && results.length > 0) {
          const maxId = results[results.length - 1].id;
          for (const row of results) {
            try { msgs.push(JSON.parse(row.payload)); } catch (e) {}
          }
          await env.DB.prepare(
            "DELETE FROM poll_msgs WHERE to_user = ? AND id <= ?"
          ).bind(user, maxId).run();
        }

        const onlineRes = await env.DB.prepare(
          "SELECT username FROM active_users WHERE last_seen > ?"
        ).bind(now - 20000).all();
        const onlineList = (onlineRes.results || []).map(r => r.username);

        return Response.json({ messages: msgs, online: onlineList }, { headers: corsHeaders });
      }

      // 5. Register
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

      // 6. Login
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

      // 7. Users List
      if (url.pathname === "/api/users" && request.method === "GET") {
        const { results } = await env.DB.prepare(
          "SELECT username, display_name FROM users ORDER BY display_name ASC"
        ).all();
        return Response.json({ users: results }, { headers: corsHeaders });
      }

      return new Response("AirCall Worker Running", { headers: corsHeaders });
    } catch (err) {
      return Response.json({ error: err.message }, { status: 500, headers: corsHeaders });
    }
  }
};
