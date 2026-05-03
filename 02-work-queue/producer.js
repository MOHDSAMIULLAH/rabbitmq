/**
 * CONCEPT 02 — Work Queue / Task Queue (Producer)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: One producer pushes MANY tasks; MULTIPLE workers consume them
 *          in round-robin. Heavy tasks are distributed fairly.
 *
 * KEY CONCEPTS:
 *  • durable: true     → queue survives broker restart (persisted to disk)
 *  • persistent: true  → individual message survives broker restart
 *  • Manual ack        → worker sends ack ONLY after finishing; if it crashes
 *                        mid-task RabbitMQ re-queues for another worker
 *  • prefetch(1)       → "Don't give me a 2nd message until I ack the 1st"
 *                        This ensures fair dispatch (slow workers get fewer tasks)
 *
 * INTERVIEW Q: What happens if a worker crashes without acking?
 * Answer: RabbitMQ detects the connection drop and re-queues the message
 *         so another worker can pick it up. No message is lost.
 *
 * HOW TO RUN:
 *   Terminal 1: node worker.js   (first worker)
 *   Terminal 2: node worker.js   (second worker — watch round-robin!)
 *   Terminal 3: node producer.js
 */

const { getChannel } = require("../shared/connection");

const QUEUE = "task_queue";

async function main() {
  const { channel } = await getChannel();

  await channel.assertQueue(QUEUE, {
    durable: true, // queue survives broker restart
  });

  const tasks = [
    "Email invoice to customer",
    "Resize 10 images",
    "Generate monthly report",
    "Send SMS OTP",
    "Sync data to warehouse",
    "Push notification to 1000 users",
    "Calculate recommendation scores",
    "Export CSV file",
  ];

  for (const task of tasks) {
    channel.sendToQueue(QUEUE, Buffer.from(task), {
      persistent: true, // message survives broker restart
    });
    console.log(`[producer] Sent task: "${task}"`);
  }

  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
