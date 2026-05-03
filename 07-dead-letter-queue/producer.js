/**
 * CONCEPT 07 — Dead Letter Queue / Dead Letter Exchange (DLX)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: Messages that FAIL (nack + no-requeue, TTL expiry, or queue overflow)
 *          are automatically routed to a "dead letter" queue for inspection/retry.
 *
 * WHEN DOES A MESSAGE BECOME "DEAD"?
 *  1. Consumer calls nack(msg, false, false)  — explicitly rejected, don't requeue
 *  2. Message TTL expires in the queue
 *  3. Queue length limit exceeded (x-max-length)
 *
 * SETUP:
 *  main_queue  ──[on dead]──► dlx_exchange ──► dead_letter_queue
 *
 * INTERVIEW Q: How do you implement retry with backoff using DLQ?
 * Answer:
 *  1. DLQ consumer reads failed message
 *  2. Checks x-death header for retry count
 *  3. If retries < max: re-publishes to main queue after delay
 *  4. If retries >= max: saves to DB as permanently failed
 *
 * HOW TO RUN:
 *   Terminal 1: node dlq-consumer.js      (dead letter handler — start FIRST)
 *   Terminal 2: node consumer.js          (main worker that rejects messages)
 *   Terminal 3: node producer.js
 */

const { getChannel } = require("../shared/connection");

const MAIN_QUEUE      = "orders_queue";
const DLX_EXCHANGE    = "orders_dlx";       // dead letter exchange
const DEAD_QUEUE      = "orders_dead";       // where dead messages land

async function main() {
  const { channel } = await getChannel();

  // 1. Declare the dead letter exchange (direct type)
  await channel.assertExchange(DLX_EXCHANGE, "direct", { durable: true });

  // 2. Declare the dead letter queue and bind it to the DLX
  await channel.assertQueue(DEAD_QUEUE, { durable: true });
  await channel.bindQueue(DEAD_QUEUE, DLX_EXCHANGE, "dead");

  // 3. Declare the MAIN queue with DLX wiring
  await channel.assertQueue(MAIN_QUEUE, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange":    DLX_EXCHANGE, // where to send dead messages
      "x-dead-letter-routing-key": "dead",       // routing key for the DLX
      // "x-message-ttl": 5000,                  // optional: auto-expire after 5s
      // "x-max-length": 10,                     // optional: overflow → dead
    },
  });

  const orders = [
    { id: "o001", item: "Laptop",  amount: 80000 },
    { id: "o002", item: "Phone",   amount: 30000 },
    { id: "o003", item: "INVALID", amount: -999  }, // this will be rejected
    { id: "o004", item: "Tablet",  amount: 45000 },
    { id: "o005", item: "NULL",    amount: null  }, // this will also be rejected
  ];

  for (const order of orders) {
    channel.sendToQueue(MAIN_QUEUE, Buffer.from(JSON.stringify(order)), {
      persistent: true,
    });
    console.log(`[producer] Queued order: ${order.id} — ${order.item}`);
  }

  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
