/**
 * CONCEPT 08 — Message TTL (Time-To-Live)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: Messages that aren't consumed within a time limit are either
 *          DROPPED or routed to a DLQ — enabling "delayed queue" pattern.
 *
 * TWO WAYS TO SET TTL:
 *  1. Queue-level  → x-message-ttl on assertQueue (applies to ALL messages)
 *  2. Per-message  → expiration property on sendToQueue (overrides per message)
 *     Rule: whichever TTL fires FIRST wins.
 *
 * POWERFUL PATTERN: TTL + DLX = Delayed Message Queue
 *  • Messages sit in a "waiting" queue with TTL but NO consumer
 *  • After TTL expires → routed to DLX → actual processing queue
 *  • Result: scheduled/delayed job processing!
 *
 * INTERVIEW Q: How do you schedule a job for 30 minutes later with RabbitMQ?
 * Answer: Publish to a TTL queue (30-min TTL, no consumer) with a DLX.
 *         After 30 min the message auto-expires and lands in the work queue.
 *
 * HOW TO RUN:
 *   Terminal 1: node consumer.js         (reads main queue — start fast!)
 *   Terminal 2: node producer.js
 *   Wait 5 seconds without running consumer → watch messages expire → go to DLQ
 */

const { getChannel } = require("../shared/connection");

const TTL_QUEUE    = "sessions_queue";    // messages expire after 5s
const DLX_EXCHANGE = "sessions_dlx";
const DLQ_NAME     = "expired_sessions";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(DLX_EXCHANGE, "direct", { durable: true });
  await channel.assertQueue(DLQ_NAME, { durable: true });
  await channel.bindQueue(DLQ_NAME, DLX_EXCHANGE, "expired");

  // Main queue: messages live max 5 seconds
  await channel.assertQueue(TTL_QUEUE, {
    durable: true,
    arguments: {
      "x-message-ttl":             5000,        // 5 seconds queue-level TTL
      "x-dead-letter-exchange":    DLX_EXCHANGE,
      "x-dead-letter-routing-key": "expired",
    },
  });

  const sessions = [
    { sessionId: "s001", userId: "u1", action: "login",   ttlMs: 5000  }, // queue TTL
    { sessionId: "s002", userId: "u2", action: "payment", ttlMs: 2000  }, // per-msg TTL (2s)
    { sessionId: "s003", userId: "u3", action: "verify",  ttlMs: null  }, // queue TTL
  ];

  for (const session of sessions) {
    const opts = { persistent: true };
    if (session.ttlMs) {
      opts.expiration = String(session.ttlMs); // MUST be a string
    }

    channel.sendToQueue(TTL_QUEUE, Buffer.from(JSON.stringify(session)), opts);
    const ttl = session.ttlMs ? `${session.ttlMs}ms` : "queue-default(5s)";
    console.log(`[producer] Queued session ${session.sessionId} | TTL: ${ttl}`);
  }

  console.log("\n[producer] Run consumer.js NOW (within 5s) to catch messages before they expire!");
  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
