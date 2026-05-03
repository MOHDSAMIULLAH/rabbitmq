/**
 * PROJECT B — Payment Service (Step 2)
 * Processes payment; on failure publishes compensation event.
 */

const { getChannel } = require("../../../shared/connection");

const EXCHANGE = "orders_pipeline";

function processPayment(order) {
  // Simulate: orders > ₹100,000 might fail (insufficient credit limit)
  if (order.amount > 100000 && Math.random() < 0.5) {
    return { success: false, reason: "Credit limit exceeded" };
  }
  return { success: true, txId: `TX-${Date.now()}` };
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("payment_service_queue", { durable: true });
  await channel.bindQueue(queue, EXCHANGE, "order.*.validated");

  channel.prefetch(3);
  console.log("[payment-service] Ready to process payments …\n");

  channel.consume(queue, async (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());
    await new Promise((r) => setTimeout(r, 500)); // simulate payment API call

    const { success, txId, reason } = processPayment(order);

    if (success) {
      console.log(`[payment-service] ✓ ${order.orderId} payment captured | txId: ${txId}`);

      channel.publish(
        EXCHANGE,
        `order.${order.orderId}.paid`,
        Buffer.from(JSON.stringify({ ...order, status: "PAID", txId })),
        { persistent: true }
      );
    } else {
      console.log(`[payment-service] ✗ ${order.orderId} payment FAILED: ${reason}`);

      // COMPENSATION: publish refund + cancellation
      channel.publish(
        EXCHANGE,
        `order.${order.orderId}.payment_failed`,
        Buffer.from(JSON.stringify({ ...order, status: "PAYMENT_FAILED", reason })),
        { persistent: true }
      );
    }

    channel.ack(msg);
  });
}

main().catch(console.error);
