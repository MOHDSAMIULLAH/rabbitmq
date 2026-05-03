/**
 * PROJECT B — Order Processing Pipeline (Saga Pattern Lite)
 * ═══════════════════════════════════════════════════════════════════════════
 * A multi-step order processing system where each step is a separate service.
 * If any step fails, compensating transactions are triggered (Saga pattern).
 *
 * PIPELINE:
 *  Order Created → [validate] → [payment] → [inventory] → [shipping] → Order Complete
 *                      ↓ fail        ↓ fail        ↓ fail
 *                  order.cancelled  payment.refund  inventory.release
 *
 * PATTERNS USED:
 *  ✓ Topic exchange for flexible routing
 *  ✓ Pipeline / choreography-based Saga
 *  ✓ Each service publishes events consumed by the next
 *  ✓ Compensation events on failure
 *  ✓ Message persistence + manual ack
 *  ✓ Dead letter queue for unrecoverable failures
 *
 * HOW TO RUN:
 *   Terminal 1: node services/validation-service.js
 *   Terminal 2: node services/payment-service.js
 *   Terminal 3: node services/inventory-service.js
 *   Terminal 4: node services/shipping-service.js
 *   Terminal 5: node order-api.js
 */

const { getChannel } = require("../../shared/connection");

const EXCHANGE = "orders_pipeline";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  // Place several test orders
  const orders = [
    { orderId: "ORD-001", userId: "u1", item: "iPhone 15",    amount: 79999, qty: 1 },
    { orderId: "ORD-002", userId: "u2", item: "Samsung TV",   amount: 45000, qty: 2 },
    { orderId: "ORD-003", userId: "u3", item: "INVALID_ITEM", amount: -100,  qty: 0 }, // will fail validation
    { orderId: "ORD-004", userId: "u4", item: "MacBook Pro",  amount: 150000,qty: 1 },
    { orderId: "ORD-005", userId: "u5", item: "AirPods",      amount: 18000, qty: 3 },
  ];

  for (const order of orders) {
    const routingKey = `order.${order.orderId}.created`;
    channel.publish(
      EXCHANGE,
      routingKey,
      Buffer.from(JSON.stringify({ ...order, status: "CREATED", createdAt: new Date() })),
      { persistent: true }
    );
    console.log(`[order-api] ✓ Order placed: ${order.orderId} — ${order.item} (₹${order.amount})`);
  }

  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
