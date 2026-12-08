const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const path = require("path");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static(path.join(__dirname, "public")));
app.get("/health", (req, res) => res.status(200).send("OK"));

// Queue of waiting users: { socket, interests: string[], joinedAt: number }
let waitingQueue = [];

function removeFromQueue(socketId) {
  waitingQueue = waitingQueue.filter((item) => item.socket.id !== socketId);
}

function getSharedInterests(listA, listB) {
  return listA.filter((tag) => listB.includes(tag));
}

io.on("connection", (socket) => {
  socket.on("find_stranger", (rawInterests) => {
    // Disconnect from any previous partner
    if (socket.partner) {
      io.to(socket.partner).emit("stranger_disconnected");
      const prevPartner = io.sockets.sockets.get(socket.partner);
      if (prevPartner) prevPartner.partner = null;
      socket.partner = null;
    }

    removeFromQueue(socket.id);

    // Clean and normalize user interests (max 10 tags)
    const interests = Array.isArray(rawInterests)
      ? [...new Set(rawInterests.map((t) => String(t).trim().toLowerCase()).filter(Boolean))].slice(0, 10)
      : [];

    // 1. Look for a waiting user with at least one matching interest
    let matchIndex = -1;
    let commonTags = [];

    if (interests.length > 0) {
      for (let i = 0; i < waitingQueue.length; i++) {
        const candidate = waitingQueue[i];
        if (!candidate.socket.connected) continue;
        const shared = getSharedInterests(interests, candidate.interests);
        if (shared.length > 0) {
          matchIndex = i;
          commonTags = shared;
          break;
        }
      }
    }

    // 2. Fallback: Match with anyone waiting (preferring users without strict tags or waiting > 3s)
    if (matchIndex === -1 && waitingQueue.length > 0) {
      for (let i = 0; i < waitingQueue.length; i++) {
        const candidate = waitingQueue[i];
        if (!candidate.socket.connected) continue;
        if (interests.length === 0 || candidate.interests.length === 0 || Date.now() - candidate.joinedAt > 3000) {
          matchIndex = i;
          break;
        }
      }
    }

    if (matchIndex !== -1) {
      const matchedItem = waitingQueue.splice(matchIndex, 1)[0];
      const partner = matchedItem.socket;

      socket.partner = partner.id;
      partner.partner = socket.id;

      socket.emit("matched", { commonTags });
      partner.emit("matched", { commonTags });
    } else {
      waitingQueue.push({ socket, interests, joinedAt: Date.now() });
      socket.emit("waiting", { interests });
    }
  });

  socket.on("send_message", (msg) => {
    if (socket.partner && typeof msg === "string" && msg.trim().length > 0) {
      io.to(socket.partner).emit("receive_message", msg.slice(0, 500));
    }
  });

  socket.on("typing", () => {
    if (socket.partner) io.to(socket.partner).emit("partner_typing");
  });

  socket.on("disconnect", () => {
    removeFromQueue(socket.id);
    if (socket.partner) {
      io.to(socket.partner).emit("stranger_disconnected");
      const partnerSocket = io.sockets.sockets.get(socket.partner);
      if (partnerSocket) partnerSocket.partner = null;
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Server running on port ${PORT}`));
