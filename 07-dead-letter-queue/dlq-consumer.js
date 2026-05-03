/**
 * CONCEPT 07 — DLQ: Dead Letter Consumer (handles failed/rejected messages)
 * ─────────────────────────────────────────────────────────────────────────────
 * This consumer reads from the dead letter queue.
 * Real-world uses:
 *  • Alert on-call engineers
 *  • Save to DB for manual inspection
 *  • Retry with exponential backoff after delay
 *  • Send refund notification
 *
 * The x-death header added by RabbitMQ contains:
 *  • count        — how many times the message was dead-lettered
 *  • reason       — "rejected" | "expired" | "maxlen"
 *  • queue        — source queue name
 *  • time         — when it died
 *  • exchange     — original exchange
 *  • routing-keys — original routing keys
 */

const { getChannel } = require("../shared/connection");

const DLX_EXCHANGE = "orders_dlx";
const DEAD_QUEUE   = "orders_dead";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(DLX_EXCHANGE, "direct", { durable: true });
  await channel.assertQueue(DEAD_QUEUE, { durable: true });
  await channel.bindQueue(DEAD_QUEUE, DLX_EXCHANGE, "dead");

  console.log("[dlq-consumer] Watching dead letter queue …\n");

  channel.consume(DEAD_QUEUE, (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());
    const xDeath = msg.properties.headers["x-death"]?.[0];

    console.log("─".repeat(60));
    console.log(`[dlq-consumer] DEAD LETTER RECEIVED`);
    console.log(`  Order ID  : ${order.id}`);
    console.log(`  Item      : ${order.item}`);
    console.log(`  Amount    : ${order.amount}`);
    if (xDeath) {
      console.log(`  Reason    : ${xDeath.reason}`);
      console.log(`  From Queue: ${xDeath.queue}`);
      console.log(`  Death Count: ${xDeath.count}`);
    }
    console.log("─".repeat(60));

    // ACK the dead letter — we've handled it (logged/alerted/saved to DB)
    channel.ack(msg);
  });
}

main().catch(console.error);
