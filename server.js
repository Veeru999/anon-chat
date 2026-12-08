const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*" },
  pingTimeout: 20000,
  pingInterval: 10000
});

app.use(express.static(path.join(__dirname, "public")));
app.get("/health", (req, res) => res.status(200).send("OK"));

// Queue of waiting users: { socket, interests: string[], joinedAt: number }
let waitingQueue = [];

function cleanQueue() {
  waitingQueue = waitingQueue.filter((item) => item.socket && item.socket.connected && !item.socket.partner);
}

function removeFromQueue(socketId) {
  waitingQueue = waitingQueue.filter((item) => item.socket.id !== socketId);
}

function getSharedInterests(listA, listB) {
  return listA.filter((tag) => listB.includes(tag));
}

function broadcastOnlineCount() {
  io.emit("online_count", io.engine.clientsCount);
}

function connectUsers(userA, userB, commonTags = []) {
  removeFromQueue(userA.socket.id);
  removeFromQueue(userB.socket.id);

  userA.socket.partner = userB.socket.id;
  userB.socket.partner = userA.socket.id;

  userA.socket.emit("matched", { commonTags });
  userB.socket.emit("matched", { commonTags });
}

function runMatchmaker() {
  cleanQueue();
  if (waitingQueue.length < 2) return;

  const now = Date.now();
  const matchedIds = new Set();

  // Pass 1: Match users who share at least one interest tag
  for (let i = 0; i < waitingQueue.length; i++) {
    const userA = waitingQueue[i];
    if (matchedIds.has(userA.socket.id) || userA.interests.length === 0) continue;

    for (let j = i + 1; j < waitingQueue.length; j++) {
      const userB = waitingQueue[j];
      if (matchedIds.has(userB.socket.id) || userB.interests.length === 0) continue;

      const shared = getSharedInterests(userA.interests, userB.interests);
      if (shared.length > 0) {
        matchedIds.add(userA.socket.id);
        matchedIds.add(userB.socket.id);
        connectUsers(userA, userB, shared);
        break;
      }
    }
  }

  // Pass 2: Pair any remaining users if they have no tags OR have waited >= 3 seconds
  const remaining = waitingQueue.filter((u) => !matchedIds.has(u.socket.id));
  let pendingUser = null;

  for (const user of remaining) {
    const waitedLongEnough = user.interests.length === 0 || (now - user.joinedAt >= 3000);
    if (!waitedLongEnough) continue;

    if (!pendingUser) {
      pendingUser = user;
    } else {
      connectUsers(pendingUser, user, []);
      pendingUser = null;
    }
  }
}

// Continuously check and pair waiting users every 1.5 seconds
setInterval(runMatchmaker, 1500);

io.on("connection", (socket) => {
  broadcastOnlineCount();

  socket.on("find_stranger", (rawInterests) => {
    if (socket.partner) {
      io.to(socket.partner).emit("stranger_disconnected");
      const prevPartner = io.sockets.sockets.get(socket.partner);
      if (prevPartner) prevPartner.partner = null;
      socket.partner = null;
    }

    removeFromQueue(socket.id);

    const interests = Array.isArray(rawInterests)
      ? [...new Set(rawInterests.map((t) => String(t).trim().toLowerCase()).filter(Boolean))].slice(0, 10)
      : [];

    waitingQueue.push({ socket, interests, joinedAt: Date.now() });
    socket.emit("waiting", { interests });

    // Run matchmaker immediately on join
    runMatchmaker();
  });

  socket.on("send_message", (msg) => {
    if (socket.partner && typeof msg === "string" && msg.trim().length > 0) {
      io.to(socket.partner).emit("receive_message", msg.slice(0, 500));
    }
  });

  socket.on("typing", (isTyping) => {
    if (socket.partner) {
      io.to(socket.partner).emit("partner_typing", Boolean(isTyping));
    }
  });

  socket.on("disconnect", () => {
    removeFromQueue(socket.id);
    if (socket.partner) {
      io.to(socket.partner).emit("stranger_disconnected");
      const partnerSocket = io.sockets.sockets.get(socket.partner);
      if (partnerSocket) partnerSocket.partner = null;
    }
    broadcastOnlineCount();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Server running on port ${PORT}`));

