/**
 * PROJECT B — Validation Service (Step 1 in pipeline)
 * Validates order data and publishes to next step or cancels.
 */

const { getChannel } = require("../../../shared/connection");

const EXCHANGE = "orders_pipeline";

function validateOrder(order) {
  if (!order.item || order.item === "INVALID_ITEM") return { valid: false, reason: "Item not found in catalog" };
  if (order.amount <= 0)   return { valid: false, reason: "Invalid amount" };
  if (order.qty <= 0)      return { valid: false, reason: "Invalid quantity" };
  if (order.qty > 10)      return { valid: false, reason: "Max order quantity is 10" };
  return { valid: true };
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("validation_service_queue", { durable: true });
  // Subscribe to all newly created orders
  await channel.bindQueue(queue, EXCHANGE, "order.*.created");

  channel.prefetch(5);
  console.log("[validation-service] Watching for new orders …\n");

  channel.consume(queue, async (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());
    const { valid, reason } = validateOrder(order);

    if (valid) {
      console.log(`[validation-service] ✓ ${order.orderId} is valid → forwarding to payment`);

      channel.publish(
        EXCHANGE,
        `order.${order.orderId}.validated`,
        Buffer.from(JSON.stringify({ ...order, status: "VALIDATED" })),
        { persistent: true }
      );
    } else {
      console.log(`[validation-service] ✗ ${order.orderId} INVALID: ${reason} → cancelling`);

      channel.publish(
        EXCHANGE,
        `order.${order.orderId}.cancelled`,
        Buffer.from(JSON.stringify({ ...order, status: "CANCELLED", cancelReason: reason })),
        { persistent: true }
      );
    }

    channel.ack(msg);
  });
}

main().catch(console.error);
