/**
 * CONCEPT 05 — Topic Exchange (Consumer)
 * ─────────────────────────────────────────────────────────────────────────────
 * Usage: node consumer.js "<pattern>"
 *
 * Try these patterns:
 *   "payment.#"       → every payment event
 *   "*.india.*"       → any event from India
 *   "*.*.error"       → all errors across all domains
 *   "#"               → all events (fanout-like)
 *   "payment.*.success" → successful payments in any region
 */

const { getChannel } = require("../shared/connection");

const EXCHANGE = "app_events";

async function main() {
  const { channel } = await getChannel();

  const pattern = process.argv[2];
  if (!pattern) {
    console.error('Usage: node consumer.js "<pattern>"');
    console.error('  e.g. node consumer.js "payment.#"');
    process.exit(1);
  }

  await channel.assertExchange(EXCHANGE, "topic", { durable: false });

  const { queue } = await channel.assertQueue("", { exclusive: true });

  // Bind with the wildcard pattern
  await channel.bindQueue(queue, EXCHANGE, pattern);

  console.log(`[consumer] Pattern: "${pattern}" → waiting for matching events …\n`);

  channel.consume(
    queue,
    (msg) => {
      if (!msg) return;
      const routingKey = msg.fields.routingKey;
      const data = JSON.parse(msg.content.toString());
      console.log(`[consumer] [${routingKey}] →`, data);
    },
    { noAck: true }
  );
}

main().catch(console.error);
