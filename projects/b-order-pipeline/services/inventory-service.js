/**
 * PROJECT B — Inventory Service (Step 3)
 */

const { getChannel } = require("../../../shared/connection");

const EXCHANGE = "orders_pipeline";

// Mock inventory
const inventory = { "iPhone 15": 5, "Samsung TV": 1, "MacBook Pro": 3, "AirPods": 10 };

function reserveInventory(order) {
  const stock = inventory[order.item] ?? 0;
  if (stock < order.qty) {
    return { success: false, reason: `Only ${stock} units available, ${order.qty} requested` };
  }
  inventory[order.item] -= order.qty;
  return { success: true, reserved: order.qty };
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("inventory_service_queue", { durable: true });
  await channel.bindQueue(queue, EXCHANGE, "order.*.paid");

  channel.prefetch(5);
  console.log("[inventory-service] Reserving stock for paid orders …\n");

  channel.consume(queue, async (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());
    const { success, reserved, reason } = reserveInventory(order);

    if (success) {
      console.log(`[inventory-service] ✓ ${order.orderId} reserved ${reserved}x ${order.item}`);

      channel.publish(
        EXCHANGE,
        `order.${order.orderId}.reserved`,
        Buffer.from(JSON.stringify({ ...order, status: "RESERVED" })),
        { persistent: true }
      );
    } else {
      console.log(`[inventory-service] ✗ ${order.orderId} inventory FAILED: ${reason}`);
      console.log(`[inventory-service] → Triggering payment refund compensation`);

      channel.publish(
        EXCHANGE,
        `order.${order.orderId}.inventory_failed`,
        Buffer.from(JSON.stringify({ ...order, status: "INVENTORY_FAILED", reason })),
        { persistent: true }
      );
    }

    channel.ack(msg);
  });
}

main().catch(console.error);
