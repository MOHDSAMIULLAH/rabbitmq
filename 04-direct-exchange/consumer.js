/**
 * CONCEPT 04 — Direct Exchange (Consumer)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pass severity levels as CLI args to subscribe to those specific levels.
 *
 * Examples:
 *   node consumer.js error                → only errors
 *   node consumer.js info warning error   → all three levels
 *   node consumer.js info                 → only info
 *
 * INTERVIEW Q: How can two consumers both receive 'error' messages?
 * Answer: Both bind their OWN queues to the exchange with the same key "error".
 *         Each gets its own copy (fanout-like behavior for that key only).
 */

const { getChannel } = require("../shared/connection");

const EXCHANGE = "logs_direct";

async function main() {
  const { channel } = await getChannel();

  const severities = process.argv.slice(2);
  if (!severities.length) {
    console.error("Usage: node consumer.js <severity> [severity...]");
    console.error("  e.g. node consumer.js error warning");
    process.exit(1);
  }

  await channel.assertExchange(EXCHANGE, "direct", { durable: false });

  // Exclusive temp queue — auto-deleted when this consumer disconnects
  const { queue } = await channel.assertQueue("", { exclusive: true });

  // Bind the same queue to the exchange once PER severity level
  for (const severity of severities) {
    await channel.bindQueue(queue, EXCHANGE, severity);
    console.log(`[consumer] Bound to exchange "${EXCHANGE}" with key "${severity}"`);
  }

  console.log(`[consumer] Listening for: [${severities.join(", ")}] …\n`);

  channel.consume(
    queue,
    (msg) => {
      if (!msg) return;
      const { severity, message } = JSON.parse(msg.content.toString());
      const label = severity.toUpperCase().padEnd(8);
      console.log(`[consumer] [${label}] ${message}`);
    },
    { noAck: true }
  );
}

main().catch(console.error);
