/**
 * CONCEPT 01 — Hello World (Consumer)
 * ─────────────────────────────────────────────────────────────────────────────
 * INTERVIEW TRAP: Why do we assertQueue in the consumer too?
 * Answer: The consumer might start BEFORE the producer creates the queue.
 * assertQueue is idempotent so calling it twice is safe.
 *
 * noAck: true  → "auto-ack" — RabbitMQ marks the message delivered as soon as
 *                it's sent to the consumer. If your process crashes mid-work,
 *                the message is LOST. Only use for fire-and-forget demos.
 */

const { getChannel } = require("../shared/connection");

const QUEUE = "hello";

async function main() {
  const { channel } = await getChannel();

  await channel.assertQueue(QUEUE, { durable: false });

  console.log(`[consumer] Waiting for messages on "${QUEUE}" …`);

  channel.consume(
    QUEUE,
    (msg) => {
      if (msg) {
        console.log(`[consumer] Received: "${msg.content.toString()}"`);
      }
    },
    { noAck: true } // auto-acknowledge — message removed from queue immediately
  );
}

main().catch(console.error);
