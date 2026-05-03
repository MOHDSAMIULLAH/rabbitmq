/**
 * CONCEPT 03 — Fanout Exchange / Pub-Sub (Publisher)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: One publisher → EVERY subscriber gets a COPY of each message.
 *          Like broadcasting — all listeners receive the same event.
 *
 * KEY CONCEPTS:
 *  • Exchange     — the routing layer BEFORE queues; producers send to exchanges
 *  • Fanout       — ignores routing key; sends copy to ALL bound queues
 *  • Binding      — the link between an exchange and a queue
 *  • Exclusive    — queue is auto-deleted when its consumer disconnects
 *  • Temporary Q  — subscriber creates its OWN queue (name = ""); broker names it
 *
 * INTERVIEW Q: What's the difference between Work Queue and Pub-Sub?
 * Answer:
 *   Work Queue → one message is processed by EXACTLY ONE worker (load balance)
 *   Pub-Sub    → one message is delivered to ALL subscribers (broadcast)
 *
 * REAL WORLD: Live scores, stock ticks, chat room broadcasts, event notifications
 *
 * HOW TO RUN:
 *   Terminal 1: node subscriber.js email    (email service)
 *   Terminal 2: node subscriber.js push     (push notification service)
 *   Terminal 3: node subscriber.js sms      (SMS service)
 *   Terminal 4: node publisher.js           (send an event)
 */

const { getChannel } = require("../shared/connection");

const EXCHANGE = "user_events"; // fanout exchange name

async function main() {
  const { channel } = await getChannel();

  // Declare a fanout exchange
  await channel.assertExchange(EXCHANGE, "fanout", {
    durable: false, // exchange removed on broker restart (demo only)
  });

  const events = [
    { type: "USER_REGISTERED", userId: "u001", email: "ali@example.com" },
    { type: "USER_LOGIN",      userId: "u002", email: "sara@example.com" },
    { type: "PASSWORD_RESET",  userId: "u003", email: "zaid@example.com" },
  ];

  for (const event of events) {
    const payload = JSON.stringify(event);

    // routingKey is "" for fanout — it's IGNORED
    channel.publish(EXCHANGE, "", Buffer.from(payload));
    console.log(`[publisher] Sent event: ${event.type} for ${event.userId}`);
  }

  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
