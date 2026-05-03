/**
 * CONCEPT 03 — Fanout Exchange / Pub-Sub (Subscriber)
 * ─────────────────────────────────────────────────────────────────────────────
 * Each subscriber creates its OWN temporary, exclusive queue and binds it to
 * the shared fanout exchange. Every subscriber gets EVERY message.
 *
 * Run as: node subscriber.js email
 *         node subscriber.js push
 *         node subscriber.js sms
 *
 * INTERVIEW TRAP: "What if no subscriber is running when the publisher sends?"
 * Answer: With temporary exclusive queues, the message is DROPPED if nobody is
 *         bound. For guaranteed delivery, use durable queues with named bindings.
 */

const { getChannel } = require("../shared/connection");

const EXCHANGE = "user_events";
const serviceType = process.argv[2] || "generic";

async function handleEvent(event, service) {
  switch (service) {
    case "email":
      console.log(`[email-service] Sending welcome email to ${event.email} (event: ${event.type})`);
      break;
    case "push":
      console.log(`[push-service]  Sending push notification to user ${event.userId} (event: ${event.type})`);
      break;
    case "sms":
      console.log(`[sms-service]   Sending SMS to user ${event.userId} (event: ${event.type})`);
      break;
    default:
      console.log(`[${service}] Received event:`, event);
  }
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "fanout", { durable: false });

  // "" = let broker assign a unique name; exclusive = auto-delete on disconnect
  const { queue } = await channel.assertQueue("", {
    exclusive: true,
  });

  // Bind our private queue to the fanout exchange (no routing key needed)
  await channel.bindQueue(queue, EXCHANGE, "");

  console.log(`[${serviceType}-subscriber] Ready. Bound to exchange "${EXCHANGE}" via queue "${queue}"`);

  channel.consume(
    queue,
    async (msg) => {
      if (!msg) return;
      const event = JSON.parse(msg.content.toString());
      await handleEvent(event, serviceType);
    },
    { noAck: true }
  );
}

main().catch(console.error);
