/**
 * CONCEPT 02 — Work Queue / Task Queue (Worker)
 * ─────────────────────────────────────────────────────────────────────────────
 * Run 2+ instances of this file to see round-robin distribution.
 *
 * CRITICAL: channel.prefetch(1)
 *   Without it, RabbitMQ pushes ALL queued messages to the first available
 *   consumer before it even starts processing. The second worker stays idle.
 *   prefetch(1) = fair dispatch = real-world behavior.
 *
 * MANUAL ACK FLOW:
 *   1. Broker delivers msg → consumer
 *   2. Consumer does work (may take seconds/minutes)
 *   3. Consumer sends channel.ack(msg)   → broker removes from queue
 *      OR channel.nack(msg, false, true) → re-queue for retry
 *      OR channel.nack(msg, false, false)→ drop / send to DLQ
 */

const { getChannel } = require("../shared/connection");

const QUEUE = "task_queue";

// Simulate variable-duration work (dots in task name = seconds of work)
function simulateWork(task) {
  const seconds = (task.match(/\./g) || []).length || 1;
  return new Promise((resolve) => setTimeout(resolve, seconds * 1000));
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertQueue(QUEUE, { durable: true });

  // FAIR DISPATCH: don't give more than 1 unacked message at a time
  channel.prefetch(1);

  console.log(`[worker] Waiting for tasks… (PID: ${process.pid})`);

  channel.consume(QUEUE, async (msg) => {
    if (!msg) return;

    const task = msg.content.toString();
    console.log(`[worker:${process.pid}] Started: "${task}"`);

    try {
      await simulateWork(task);
      channel.ack(msg); // ACK: remove from queue — work is done
      console.log(`[worker:${process.pid}] Done:    "${task}"`);
    } catch (err) {
      // NACK with requeue=true: put back in queue for retry
      channel.nack(msg, false, true);
      console.error(`[worker:${process.pid}] Failed, re-queued: "${task}"`);
    }
  });
}

main().catch(console.error);
