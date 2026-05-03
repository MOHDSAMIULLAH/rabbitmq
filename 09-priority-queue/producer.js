/**
 * CONCEPT 09 — Priority Queue (Producer)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: Messages with HIGHER priority are consumed FIRST, even if they
 *          arrive AFTER lower-priority messages.
 *
 * SETUP:
 *  • Declare queue with x-max-priority (1–255, typical: 10)
 *  • Set priority property (0 = lowest, max = highest) on each message
 *
 * HOW IT WORKS INTERNALLY:
 *  RabbitMQ maintains priority sub-queues internally. The consumer always
 *  pulls from the highest non-empty priority bucket first.
 *
 * REAL-WORLD USE CASES:
 *  • Payment processing: premium users get priority
 *  • Support tickets: P1 incidents processed before P3
 *  • Notification: transactional (OTP) > promotional
 *  • Job scheduling: urgent reports before batch exports
 *
 * INTERVIEW TRAP:
 *  Q: Does priority work if the consumer is faster than the producer?
 *  A: NO. Priority only matters when messages QUEUE UP (backpressure).
 *     If consumer processes each message before the next arrives, all
 *     messages are processed in FIFO order regardless of priority.
 *
 * HOW TO RUN:
 *   Terminal 1: node consumer.js       (start AFTER producer so queue fills up)
 *   Terminal 2: node producer.js       (fills the queue with mixed priorities)
 *   Watch the consumer drain highest priority first!
 */

const { getChannel } = require("../shared/connection");

const QUEUE = "support_tickets";

async function main() {
  const { channel } = await getChannel();

  await channel.assertQueue(QUEUE, {
    durable: true,
    arguments: {
      "x-max-priority": 10, // enable priority; 10 priority levels (0–10)
    },
  });

  const tickets = [
    { id: "T001", issue: "App crashes on login",         priority: 10 }, // P1 — Critical
    { id: "T002", issue: "Wrong currency on invoice",     priority: 7  }, // P2 — High
    { id: "T003", issue: "Slow loading on search",        priority: 5  }, // P3 — Medium
    { id: "T004", issue: "Feature request: dark mode",    priority: 1  }, // P5 — Low
    { id: "T005", issue: "Payment gateway down",          priority: 10 }, // P1 — Critical
    { id: "T006", issue: "Profile photo not showing",     priority: 3  }, // P4 — Low
    { id: "T007", issue: "OTP not received",              priority: 9  }, // P1 — High
    { id: "T008", issue: "Wrong profile data shown",      priority: 6  }, // P2
  ];

  for (const ticket of tickets) {
    channel.sendToQueue(
      QUEUE,
      Buffer.from(JSON.stringify(ticket)),
      {
        persistent: true,
        priority:   ticket.priority, // 0 (lowest) to x-max-priority (highest)
      }
    );
    console.log(`[producer] Queued: [P${ticket.priority}] ${ticket.id} — ${ticket.issue}`);
  }

  console.log("\n[producer] All tickets queued. Now start consumer.js to see priority order!");
  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
