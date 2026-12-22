const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;

// HTTP server ringan agar hosting gratis (seperti Render) mendeteksi port aktif
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Monopoli WebSocket Server aktif!");
});

const wss = new WebSocketServer({ server });

// roomCode -> { clients: Set<WebSocket>, state: object | null }
const rooms = new Map();

function getOrCreateRoom(roomCode) {
  if (!rooms.has(roomCode)) {
    rooms.set(roomCode, { clients: new Set(), state: null });
  }
  return rooms.get(roomCode);
}

wss.on("connection", (ws) => {
  let joinedRoom = null;

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === "join" && msg.roomCode) {
      const code = String(msg.roomCode).trim().toUpperCase();
      joinedRoom = code;
      const room = getOrCreateRoom(code);
      room.clients.add(ws);

      // Kirim state terakhir jika room sudah berjalan
      if (room.state) {
        ws.send(JSON.stringify({
          type: "sync",
          roomCode: code,
          senderId: "server",
          state: room.state
        }));
      }
      return;
    }

    if (msg.type === "sync" && msg.roomCode && msg.state) {
      const code = String(msg.roomCode).trim().toUpperCase();
      const room = getOrCreateRoom(code);
      room.state = msg.state;

      // Broadcast ke semua HP lain di room yang sama
      for (const client of room.clients) {
        if (client !== ws && client.readyState === 1) {
          client.send(JSON.stringify({
            type: "sync",
            roomCode: code,
            senderId: msg.senderId || "remote",
            state: msg.state
          }));
        }
      }
    }
  });

  ws.on("close", () => {
    if (joinedRoom && rooms.has(joinedRoom)) {
      const room = rooms.get(joinedRoom);
      room.clients.delete(ws);
      if (room.clients.size === 0) {
        rooms.delete(joinedRoom);
      }
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Server berjalan di port ${PORT}`);
});
