/**
 * CONCEPT 07 — DLQ: Main Consumer (rejects bad orders → they go to DLQ)
 */

const { getChannel } = require("../shared/connection");

const MAIN_QUEUE   = "orders_queue";
const DLX_EXCHANGE = "orders_dlx";
const DEAD_QUEUE   = "orders_dead";

function isValidOrder(order) {
  return order.amount > 0 && order.item !== "INVALID" && order.item !== "NULL";
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(DLX_EXCHANGE, "direct", { durable: true });
  await channel.assertQueue(DEAD_QUEUE, { durable: true });
  await channel.bindQueue(DEAD_QUEUE, DLX_EXCHANGE, "dead");

  await channel.assertQueue(MAIN_QUEUE, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange":    DLX_EXCHANGE,
      "x-dead-letter-routing-key": "dead",
    },
  });

  channel.prefetch(1);

  console.log("[consumer] Waiting for orders …\n");

  channel.consume(MAIN_QUEUE, async (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());
    console.log(`[consumer] Processing order: ${order.id} — ${order.item} (₹${order.amount})`);

    if (isValidOrder(order)) {
      // Simulate processing time
      await new Promise((r) => setTimeout(r, 300));
      channel.ack(msg);
      console.log(`[consumer] ✓ Order ${order.id} processed successfully`);
    } else {
      // REJECT without requeue → message goes to DLX → DEAD_QUEUE
      channel.nack(msg, false, false);
      console.log(`[consumer] ✗ Order ${order.id} REJECTED (invalid data) → sent to DLQ`);
    }
  });
}

main().catch(console.error);
