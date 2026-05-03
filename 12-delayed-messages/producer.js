/**
 * CONCEPT 12 — Delayed Messages (Scheduled Jobs via TTL + DLX)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: Schedule a message to be processed AFTER a specific delay.
 *          No external scheduler (cron/Agenda) needed!
 *
 * HOW IT WORKS:
 *  1. "Waiting room" queue  → NO consumer, has TTL, bound to DLX
 *  2. Publish message with per-message expiration = delay in ms
 *  3. After delay: message expires → routed via DLX → actual work queue
 *  4. Worker processes from work queue at the right time
 *
 * DIAGRAM:
 *  Producer → delay_queue (TTL=Xms, no consumer) → [expires] → dlx → work_queue → Worker
 *
 * INTERVIEW Q: What are the limitations of this delay approach?
 * Answer:
 *  • RabbitMQ only checks head-of-queue for expiry. If a 60s message is
 *    behind a 300s message, it won't expire until the 300s message is gone.
 *    Use separate delay queues per delay duration, OR use the official
 *    rabbitmq_delayed_message_exchange plugin (more precise).
 *  • For production, consider: rabbitmq-delayed-message-exchange plugin
 *    or a dedicated scheduler (Bull/BullMQ with Redis).
 *
 * HOW TO RUN:
 *   Terminal 1: node consumer.js     (start first)
 *   Terminal 2: node producer.js     (schedules jobs at different delays)
 *   Watch jobs arrive at the scheduled times!
 */

const { getChannel } = require("../shared/connection");

const DELAY_EXCHANGE = "delayed_jobs_dlx";
const DELAY_QUEUE    = "delayed_jobs_waiting"; // NO consumer here — waiting room
const WORK_QUEUE     = "delayed_jobs_ready";   // workers read from here

async function setupQueues(channel) {
  // DLX that routes expired messages to the work queue
  await channel.assertExchange(DELAY_EXCHANGE, "direct", { durable: true });

  // Work queue — workers read from here
  await channel.assertQueue(WORK_QUEUE, { durable: true });
  await channel.bindQueue(WORK_QUEUE, DELAY_EXCHANGE, "ready");

  // Waiting room — NO consumer; messages expire here and go to DLX
  await channel.assertQueue(DELAY_QUEUE, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange":    DELAY_EXCHANGE,
      "x-dead-letter-routing-key": "ready",
      // No x-message-ttl here — we use per-message expiration for flexible delays
    },
  });
}

async function scheduleJob(channel, job, delayMs) {
  const eta = new Date(Date.now() + delayMs).toISOString();
  console.log(`[scheduler] Job "${job.name}" scheduled for ${eta} (in ${delayMs}ms)`);

  channel.sendToQueue(
    DELAY_QUEUE,
    Buffer.from(JSON.stringify({ ...job, scheduledFor: eta })),
    {
      persistent:  true,
      expiration:  String(delayMs), // per-message TTL (ms as string)
    }
  );
}

async function main() {
  const { channel } = await getChannel();

  await setupQueues(channel);

  const now = Date.now();

  // Schedule jobs at different delays
  await scheduleJob(channel, { name: "Send welcome email",      type: "email"  }, 3000);
  await scheduleJob(channel, { name: "Remind about profile",    type: "push"   }, 5000);
  await scheduleJob(channel, { name: "Weekly digest",           type: "email"  }, 8000);
  await scheduleJob(channel, { name: "Inactive user warning",   type: "sms"    }, 10000);

  console.log(`\n[scheduler] All jobs scheduled. Workers will receive them at the right times.`);
  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
