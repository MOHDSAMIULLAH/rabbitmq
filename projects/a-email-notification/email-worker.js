/**
 * PROJECT A — Email Worker
 * Simulates an email delivery service with retry on failure.
 */

const { getChannel } = require("../../shared/connection");

const EXCHANGE     = "notifications";
const EMAIL_QUEUE  = "notifications.email";
const DLX_EXCHANGE = "notifications.dlx";
const DLQ_NAME     = "notifications.failed";
const MAX_RETRIES  = 3;

const TEMPLATES = {
  WELCOME:         (d) => `Hi ${d.name}! Welcome to PaakNikah. Your journey starts here.`,
  PAYMENT_RECEIPT: (d) => `Payment of ₹${d.amount} received. Transaction ID: ${d.txId}`,
  WEEKLY_DIGEST:   (d) => `Your weekly digest: ${d.posts} new profiles match your preferences.`,
  PROMOTION:       (d) => `Exclusive offer: ${d.discount} off on premium subscription!`,
  PASSWORD_RESET:  (d) => `Reset your password: ${d.link}`,
  ANNOUNCEMENT:    (d) => `Important update from PaakNikah team.`,
};

// Simulate 20% failure rate for demo purposes
function simulateEmailSend(notif) {
  if (Math.random() < 0.2) throw new Error("SMTP connection timeout");
  return true;
}

function getRetryCount(msg) {
  const xDeath = msg.properties.headers?.["x-death"];
  if (!xDeath || !xDeath.length) return 0;
  return xDeath[0].count || 0;
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "direct", { durable: true });
  await channel.assertExchange(DLX_EXCHANGE, "direct", { durable: true });
  await channel.assertQueue(DLQ_NAME, { durable: true });
  await channel.bindQueue(DLQ_NAME, DLX_EXCHANGE, "failed");
  await channel.assertQueue(EMAIL_QUEUE, {
    durable: true,
    arguments: {
      "x-max-priority":            5,
      "x-dead-letter-exchange":    DLX_EXCHANGE,
      "x-dead-letter-routing-key": "failed",
    },
  });
  await channel.bindQueue(EMAIL_QUEUE, EXCHANGE, "email");

  channel.prefetch(5); // process 5 emails concurrently

  console.log("[email-worker] Ready to deliver emails …\n");

  channel.consume(EMAIL_QUEUE, async (msg) => {
    if (!msg) return;

    const notif = JSON.parse(msg.content.toString());
    const retryCount = getRetryCount(msg);

    try {
      simulateEmailSend(notif);

      const template = TEMPLATES[notif.type];
      const body = template ? template(notif.data) : "Notification from PaakNikah";

      console.log(`[email-worker] ✓ SENT to ${notif.to}`);
      console.log(`  Type   : ${notif.type}`);
      console.log(`  Body   : ${body}\n`);

      channel.ack(msg);
    } catch (err) {
      console.error(`[email-worker] ✗ FAILED: ${notif.to} | ${err.message} | retry: ${retryCount}/${MAX_RETRIES}`);

      if (retryCount < MAX_RETRIES) {
        // Re-queue for retry (simple requeue; for backoff, use a delay queue)
        channel.nack(msg, false, true);
      } else {
        // Max retries exceeded → send to DLQ
        console.error(`[email-worker] ⚠ Max retries exceeded. Sending to DLQ.`);
        channel.nack(msg, false, false);
      }
    }
  });

  // Monitor DLQ
  channel.consume(DLQ_NAME, (msg) => {
    if (!msg) return;
    const notif = JSON.parse(msg.content.toString());
    console.log(`[DLQ] Permanently failed email to: ${notif.to} (type: ${notif.type})`);
    // Real-world: alert on-call, log to DB, notify admin
    channel.ack(msg);
  });
}

main().catch(console.error);
