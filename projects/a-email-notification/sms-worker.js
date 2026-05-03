/**
 * PROJECT A — SMS Worker
 * Simulates an SMS delivery service (Twilio/AWS SNS style).
 */

const { getChannel } = require("../../shared/connection");

const EXCHANGE     = "notifications";
const SMS_QUEUE    = "notifications.sms";
const DLX_EXCHANGE = "notifications.dlx";
const DLQ_NAME     = "notifications.failed";

const SMS_TEMPLATES = {
  OTP:           (d) => `[PaakNikah] Your OTP is: ${d.otp}. Valid for 5 minutes. DO NOT SHARE.`,
  ACCOUNT_LOCKED:(d) => `[PaakNikah] Your account was locked: ${d.reason}. Contact support.`,
  PROMOTION:     (d) => `[PaakNikah] Special offer: ${d.discount} off! Visit paaknikah.com`,
};

function simulateSMSSend(notif) {
  if (Math.random() < 0.1) throw new Error("Provider API rate limit exceeded");
  return true;
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "direct", { durable: true });
  await channel.assertExchange(DLX_EXCHANGE, "direct", { durable: true });
  await channel.assertQueue(DLQ_NAME, { durable: true });
  await channel.bindQueue(DLQ_NAME, DLX_EXCHANGE, "failed");
  await channel.assertQueue(SMS_QUEUE, {
    durable: true,
    arguments: {
      "x-max-priority":            5,
      "x-dead-letter-exchange":    DLX_EXCHANGE,
      "x-dead-letter-routing-key": "failed",
    },
  });
  await channel.bindQueue(SMS_QUEUE, EXCHANGE, "sms");

  channel.prefetch(3);
  console.log("[sms-worker] Ready to deliver SMS …\n");

  channel.consume(SMS_QUEUE, async (msg) => {
    if (!msg) return;

    const notif = JSON.parse(msg.content.toString());

    try {
      simulateSMSSend(notif);

      const template = SMS_TEMPLATES[notif.type];
      const body = template ? template(notif.data) : "Message from PaakNikah";

      console.log(`[sms-worker] ✓ SENT to ${notif.to}`);
      console.log(`  Type   : ${notif.type}`);
      console.log(`  Body   : ${body}\n`);

      channel.ack(msg);
    } catch (err) {
      console.error(`[sms-worker] ✗ FAILED: ${notif.to} | ${err.message}`);
      channel.nack(msg, false, false); // SMS often shouldn't retry (duplicate OTP risk)
    }
  });
}

main().catch(console.error);
