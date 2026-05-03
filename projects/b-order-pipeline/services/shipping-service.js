/**
 * PROJECT B — Shipping Service (Step 4 — Final Step)
 * Also handles all compensation/failure events for logging.
 */

const { getChannel } = require("../../../shared/connection");

const EXCHANGE = "orders_pipeline";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  // Main queue: process reserved orders for shipping
  const { queue: shippingQ } = await channel.assertQueue("shipping_service_queue", { durable: true });
  await channel.bindQueue(shippingQ, EXCHANGE, "order.*.reserved");

  // Audit queue: catch ALL order events for logging/reporting
  const { queue: auditQ } = await channel.assertQueue("order_audit_queue", { durable: true });
  await channel.bindQueue(auditQ, EXCHANGE, "order.#"); // wildcard — all order events

  channel.prefetch(5);
  console.log("[shipping-service] Ready to dispatch orders …");
  console.log("[audit-log] Capturing all order events …\n");

  // Shipping handler
  channel.consume(shippingQ, async (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());
    await new Promise((r) => setTimeout(r, 300));

    const trackingId = `SHIP-${Date.now()}`;
    console.log(`[shipping-service] ✓ ${order.orderId} DISPATCHED`);
    console.log(`  Item       : ${order.item} x${order.qty}`);
    console.log(`  Tracking   : ${trackingId}`);
    console.log(`  Customer   : ${order.userId}\n`);

    channel.publish(
      EXCHANGE,
      `order.${order.orderId}.completed`,
      Buffer.from(JSON.stringify({ ...order, status: "COMPLETED", trackingId })),
      { persistent: true }
    );

    channel.ack(msg);
  });

  // Audit log handler
  channel.consume(auditQ, (msg) => {
    if (!msg) return;

    const event = JSON.parse(msg.content.toString());
    const routingKey = msg.fields.routingKey;
    const status = event.status || "UNKNOWN";

    const statusIcons = {
      CREATED:          "🆕",
      VALIDATED:        "✅",
      PAID:             "💳",
      RESERVED:         "📦",
      COMPLETED:        "🎉",
      CANCELLED:        "❌",
      PAYMENT_FAILED:   "💸",
      INVENTORY_FAILED: "⚠️",
    };
    const icon = statusIcons[status] || "📝";

    console.log(`[audit] ${icon} [${routingKey}] → ${event.orderId} | Status: ${status}`);
    channel.ack(msg);
  });
}

main().catch(console.error);
