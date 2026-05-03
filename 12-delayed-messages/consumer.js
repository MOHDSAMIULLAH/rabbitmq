/**
 * CONCEPT 12 — Delayed Messages (Worker)
 */

const { getChannel } = require("../shared/connection");

const DELAY_EXCHANGE = "delayed_jobs_dlx";
const DELAY_QUEUE    = "delayed_jobs_waiting";
const WORK_QUEUE     = "delayed_jobs_ready";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(DELAY_EXCHANGE, "direct", { durable: true });
  await channel.assertQueue(WORK_QUEUE, { durable: true });
  await channel.bindQueue(WORK_QUEUE, DELAY_EXCHANGE, "ready");
  await channel.assertQueue(DELAY_QUEUE, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange":    DELAY_EXCHANGE,
      "x-dead-letter-routing-key": "ready",
    },
  });

  channel.prefetch(1);
  console.log("[worker] Waiting for scheduled jobs to arrive …\n");

  channel.consume(WORK_QUEUE, async (msg) => {
    if (!msg) return;

    const job = JSON.parse(msg.content.toString());
    const arrivedAt = new Date().toISOString();
    const scheduledFor = job.scheduledFor;

    console.log("─".repeat(60));
    console.log(`[worker] JOB EXECUTED`);
    console.log(`  Name        : ${job.name}`);
    console.log(`  Type        : ${job.type}`);
    console.log(`  Scheduled   : ${scheduledFor}`);
    console.log(`  Arrived at  : ${arrivedAt}`);
    console.log("─".repeat(60) + "\n");

    await new Promise((r) => setTimeout(r, 100));
    channel.ack(msg);
  });
}

main().catch(console.error);
