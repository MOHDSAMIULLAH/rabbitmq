/**
 * PROJECT A — Email Notification System
 * ═══════════════════════════════════════════════════════════════════════════
 * A production-style email notification service using RabbitMQ.
 *
 * ARCHITECTURE:
 *  ┌─────────────┐     ┌─────────────────────┐     ┌──────────────────────┐
 *  │  API / App  │────►│  notifications       │────►│  email-worker.js     │
 *  │  (sender)   │     │  exchange (direct)   │     │  (sends emails)      │
 *  └─────────────┘     └──────────┬──────────┘     └──────────────────────┘
 *                                 │                  ┌──────────────────────┐
 *                                 ├─────────────────►│  sms-worker.js       │
 *                                 │                  └──────────────────────┘
 *                                 │                  ┌──────────────────────┐
 *                                 └─────────────────►│  push-worker.js      │
 *                                                    └──────────────────────┘
 *
 * FEATURES DEMONSTRATED:
 *  ✓ Direct exchange routing by notification type
 *  ✓ Priority queue (transactional > marketing > informational)
 *  ✓ DLQ for failed deliveries
 *  ✓ Retry logic with exponential backoff via x-death count
 *  ✓ Manual ACK with proper error handling
 *  ✓ Message persistence
 *
 * HOW TO RUN:
 *   Terminal 1: node email-worker.js
 *   Terminal 2: node sms-worker.js
 *   Terminal 3: node sender.js
 */

const { getChannel } = require("../../shared/connection");

const EXCHANGE           = "notifications";
const EMAIL_QUEUE        = "notifications.email";
const SMS_QUEUE          = "notifications.sms";
const DLX_EXCHANGE       = "notifications.dlx";
const DLQ_NAME           = "notifications.failed";
const MAX_RETRIES        = 3;

async function setupInfrastructure(channel) {
  // Main routing exchange
  await channel.assertExchange(EXCHANGE, "direct", { durable: true });

  // DLX for failed notifications
  await channel.assertExchange(DLX_EXCHANGE, "direct", { durable: true });
  await channel.assertQueue(DLQ_NAME, { durable: true });
  await channel.bindQueue(DLQ_NAME, DLX_EXCHANGE, "failed");

  const queueArgs = {
    durable:   true,
    arguments: {
      "x-max-priority":            5,
      "x-dead-letter-exchange":    DLX_EXCHANGE,
      "x-dead-letter-routing-key": "failed",
    },
  };

  await channel.assertQueue(EMAIL_QUEUE, queueArgs);
  await channel.assertQueue(SMS_QUEUE,   queueArgs);

  await channel.bindQueue(EMAIL_QUEUE, EXCHANGE, "email");
  await channel.bindQueue(SMS_QUEUE,   EXCHANGE, "sms");
}

function getPriority(notificationType) {
  // transactional (OTP, payment) = highest priority
  const priorities = {
    OTP:             5,
    PAYMENT_RECEIPT: 5,
    ACCOUNT_LOCKED:  4,
    WELCOME:         3,
    PASSWORD_RESET:  4,
    WEEKLY_DIGEST:   1,
    PROMOTION:       1,
    ANNOUNCEMENT:    2,
  };
  return priorities[notificationType] || 2;
}

async function main() {
  const { channel } = await getChannel();

  await setupInfrastructure(channel);

  const notifications = [
    { to: "ali@example.com",   channel: "email", type: "WELCOME",         data: { name: "Ali" } },
    { to: "+91-9876543210",    channel: "sms",   type: "OTP",             data: { otp: "847291" } },
    { to: "sara@example.com",  channel: "email", type: "PAYMENT_RECEIPT", data: { amount: 5000, txId: "T001" } },
    { to: "zaid@example.com",  channel: "email", type: "WEEKLY_DIGEST",   data: { posts: 12 } },
    { to: "+91-9812345678",    channel: "sms",   type: "ACCOUNT_LOCKED",  data: { reason: "5 failed attempts" } },
    { to: "hana@example.com",  channel: "email", type: "PROMOTION",       data: { discount: "30%" } },
    { to: "omar@example.com",  channel: "email", type: "PASSWORD_RESET",  data: { link: "https://…/reset/abc123" } },
    { to: "+91-9988776655",    channel: "sms",   type: "OTP",             data: { otp: "123456" } },
  ];

  for (const notif of notifications) {
    const priority = getPriority(notif.type);
    const routingKey = notif.channel; // "email" or "sms"

    channel.publish(
      EXCHANGE,
      routingKey,
      Buffer.from(JSON.stringify(notif)),
      {
        persistent:  true,
        priority,
        messageId:   `msg-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
        timestamp:   Math.floor(Date.now() / 1000),
      }
    );

    console.log(
      `[sender] → [${notif.channel.toUpperCase()}] [P${priority}] ` +
      `${notif.type} to ${notif.to}`
    );
  }

  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
