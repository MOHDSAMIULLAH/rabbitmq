/**
 * CONCEPT 09 — Priority Queue (Consumer)
 * Processes tickets in PRIORITY ORDER (10 → 1), not FIFO order.
 */

const { getChannel } = require("../shared/connection");

const QUEUE = "support_tickets";

async function main() {
  const { channel } = await getChannel();

  await channel.assertQueue(QUEUE, {
    durable: true,
    arguments: { "x-max-priority": 10 },
  });

  channel.prefetch(1);

  console.log("[consumer] Processing tickets by priority (highest first) …\n");
  let processed = 0;

  channel.consume(QUEUE, async (msg) => {
    if (!msg) return;
    processed++;

    const ticket = JSON.parse(msg.content.toString());
    const bar = "█".repeat(ticket.priority) + "░".repeat(10 - ticket.priority);
    console.log(
      `[${String(processed).padStart(2, "0")}] Priority [${bar}] ${ticket.priority}/10 | ` +
      `${ticket.id}: ${ticket.issue}`
    );

    await new Promise((r) => setTimeout(r, 200)); // simulate work
    channel.ack(msg);
  });
}

main().catch(console.error);
