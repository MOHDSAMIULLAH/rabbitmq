/**
 * PROJECT D — Microservices Event Bus
 * ═══════════════════════════════════════════════════════════════════════════
 * A full event-driven architecture where services communicate ONLY through
 * events — no direct HTTP calls between services.
 *
 * SERVICES:
 *  ┌──────────────────┐     ┌────────────────────────────────────────────┐
 *  │  user-service    │────►│            events exchange (topic)          │
 *  │  match-service   │────►│                                             │
 *  │  chat-service    │────►│  user.registered   → match-service listens  │
 *  └──────────────────┘     │  match.accepted    → chat-service listens   │
 *                           │  chat.message.sent → notif-service listens  │
 *                           │  user.subscription → match-service listens  │
 *                           └────────────────────────────────────────────┘
 *
 * ADVANCED PATTERNS:
 *  ✓ Event-driven choreography (no central orchestrator)
 *  ✓ Each service owns its own queue (durable, named)
 *  ✓ Events are immutable facts with schema versioning
 *  ✓ Idempotency via eventId (skip duplicate processing)
 *  ✓ Saga: user registration triggers cascading events
 *
 * HOW TO RUN (all in separate terminals):
 *   node services/match-service.js
 *   node services/chat-service.js
 *   node services/notification-service.js
 *   node services/analytics-service.js
 *   node event-bus.js              ← publishes sample events
 */

const { getChannel } = require("../../shared/connection");

const BUS_EXCHANGE = "paaknikah_events";

// Canonical event factory — every event follows this schema
function createEvent(type, payload, version = "v1") {
  return {
    eventId:   `evt-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
    type,
    version,
    timestamp: new Date().toISOString(),
    payload,
  };
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(BUS_EXCHANGE, "topic", { durable: true });

  console.log("[event-bus] Publishing domain events …\n");

  // === USER REGISTRATION SAGA ===
  await publish(channel, "user.registered", createEvent("user.registered", {
    userId: "u001", name: "Ali Hassan", email: "ali@example.com",
    age: 28, gender: "male", city: "Delhi", plan: "free",
  }));

  await delay(200);

  await publish(channel, "user.registered", createEvent("user.registered", {
    userId: "u002", name: "Sara Khan", email: "sara@example.com",
    age: 26, gender: "female", city: "Delhi", plan: "premium",
  }));

  await delay(300);

  // === MATCH EVENTS ===
  await publish(channel, "match.request.sent", createEvent("match.request.sent", {
    senderId: "u001", receiverId: "u002", message: "Assalamu Alaikum",
  }));

  await delay(200);

  await publish(channel, "match.request.accepted", createEvent("match.request.accepted", {
    matchId: "m001", user1Id: "u001", user2Id: "u002", acceptedAt: new Date().toISOString(),
  }));

  await delay(200);

  // === CHAT EVENT ===
  await publish(channel, "chat.message.sent", createEvent("chat.message.sent", {
    matchId: "m001", senderId: "u001", receiverId: "u002",
    message: "Alhamdulillah, happy to connect!", sentAt: new Date().toISOString(),
  }));

  await delay(200);

  // === SUBSCRIPTION EVENT ===
  await publish(channel, "user.subscription.upgraded", createEvent("user.subscription.upgraded", {
    userId: "u001", fromPlan: "free", toPlan: "premium", validUntil: "2026-12-31",
  }));

  await delay(200);

  // === PROFILE VIEW ===
  await publish(channel, "user.profile.viewed", createEvent("user.profile.viewed", {
    viewerId: "u002", profileId: "u001", viewedAt: new Date().toISOString(),
  }));

  console.log("\n[event-bus] All events published.");
  setTimeout(() => process.exit(0), 500);
}

async function publish(channel, routingKey, event) {
  channel.publish(
    BUS_EXCHANGE,
    routingKey,
    Buffer.from(JSON.stringify(event)),
    { persistent: true, messageId: event.eventId }
  );
  console.log(`[event-bus] → [${routingKey}] | eventId: ${event.eventId.slice(0, 20)}…`);
}

function delay(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

main().catch(console.error);
