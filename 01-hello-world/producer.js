/**
 * CONCEPT 01 — Hello World
 * ─────────────────────────────────────────────────────────────────────────────
 * The simplest possible pattern: one producer sends ONE message to a named
 * queue; one consumer reads it and prints it.
 *
 * KEY TERMS TO KNOW FOR INTERVIEWS:
 *  • Queue       — a buffer that stores messages until a consumer reads them
 *  • Producer    — the app that sends messages
 *  • Consumer    — the app that receives and processes messages
 *  • assertQueue — idempotent: creates the queue if it doesn't exist;
 *                  returns metadata if it already exists
 *
 * HOW TO RUN:
 *   Terminal 1: node consumer.js
 *   Terminal 2: node producer.js
 */

const { getChannel } = require("../shared/connection");

const QUEUE = "hello";

async function main() {
  const { channel } = await getChannel();

  // assertQueue is IDEMPOTENT — safe to call from both producer & consumer
  await channel.assertQueue(QUEUE, {
    durable: false, // queue survives broker restart? NO (just demo)
  });

  const message = "Hello, RabbitMQ! 🐇";
  channel.sendToQueue(QUEUE, Buffer.from(message));

  console.log(`[producer] Sent: "${message}"`);

  // Give time for the message to flush before closing
  setTimeout(async () => {
    process.exit(0);
  }, 500);
}

main().catch(console.error);
