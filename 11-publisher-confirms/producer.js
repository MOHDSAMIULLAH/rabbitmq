/**
 * CONCEPT 11 — Publisher Confirms (Reliable Publishing)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: Producer waits for broker to CONFIRM that each message was
 *          safely received and persisted before moving on.
 *
 * WITHOUT CONFIRMS:
 *  • sendToQueue is fire-and-forget
 *  • If broker crashes between send and persist → message is LOST silently
 *  • Producer has NO WAY to know the message was lost
 *
 * WITH CONFIRMS (confirmChannel):
 *  • Broker sends ACK when message is safely stored
 *  • Producer can RETRY on NACK or timeout
 *  • Trade-off: slower throughput but guaranteed delivery
 *
 * THREE CONFIRM STRATEGIES:
 *  1. waitForConfirms()         → wait after EACH message (slowest, simplest)
 *  2. waitForConfirms() batched → wait after N messages (balanced)
 *  3. confirm events (async)    → channel.on('ack'/'nack') (fastest, complex)
 *
 * INTERVIEW Q: Publisher confirms vs. consumer acks — what's the difference?
 * Answer:
 *  • Consumer ACK = consumer → broker: "I processed the message safely"
 *  • Publisher CONFIRM = broker → producer: "I received your message safely"
 *  They protect DIFFERENT legs of the message journey.
 *
 * HOW TO RUN: node producer.js
 */

const { getChannel } = require("../shared/connection");

const QUEUE = "confirmed_orders";

async function strategy1_perMessage(channel) {
  console.log("\n[strategy-1] Per-message confirms (slowest, safest)\n" + "─".repeat(50));
  const start = Date.now();

  for (let i = 1; i <= 5; i++) {
    channel.sendToQueue(QUEUE, Buffer.from(`Order-${i}`), { persistent: true });
    await channel.waitForConfirms(); // blocks until broker ACKs this message
    console.log(`  ✓ Message ${i} confirmed by broker`);
  }

  console.log(`  Total time: ${Date.now() - start}ms`);
}

async function strategy2_batched(channel) {
  console.log("\n[strategy-2] Batch confirms (send 5, then wait once)\n" + "─".repeat(50));
  const start = Date.now();
  const BATCH = 5;

  for (let i = 6; i <= 15; i++) {
    channel.sendToQueue(QUEUE, Buffer.from(`Order-${i}`), { persistent: true });
    if (i % BATCH === 0) {
      await channel.waitForConfirms();
      console.log(`  ✓ Batch [${i - BATCH + 1}–${i}] confirmed`);
    }
  }

  console.log(`  Total time: ${Date.now() - start}ms`);
}

async function strategy3_async(channel) {
  console.log("\n[strategy-3] Async confirms (fastest, non-blocking)\n" + "─".repeat(50));
  const start = Date.now();
  let confirmed = 0;
  let nacked = 0;

  // Listen for async confirm events
  channel.on("ack", (seqNo) => {
    confirmed++;
    console.log(`  ✓ Seq ${seqNo} confirmed | total confirmed: ${confirmed}`);
  });

  channel.on("nack", (seqNo) => {
    nacked++;
    console.error(`  ✗ Seq ${seqNo} NACKED — should retry!`);
  });

  for (let i = 16; i <= 20; i++) {
    channel.sendToQueue(QUEUE, Buffer.from(`Order-${i}`), { persistent: true });
  }

  // Wait a moment for all confirms to arrive
  await new Promise((r) => setTimeout(r, 1000));
  console.log(`  Total time: ${Date.now() - start}ms | confirmed: ${confirmed} | nacked: ${nacked}`);
}

async function main() {
  const { connection } = await getChannel();

  // confirmChannel — special channel type that enables publisher confirms
  const channel = await connection.createConfirmChannel();

  await channel.assertQueue(QUEUE, { durable: true });

  await strategy1_perMessage(channel);
  await strategy2_batched(channel);
  await strategy3_async(channel);

  console.log("\n[done] All strategies complete");
  process.exit(0);
}

main().catch(console.error);
