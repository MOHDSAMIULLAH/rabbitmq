/**
 * CONCEPT 05 — Topic Exchange (Producer)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: Route messages using WILDCARD routing keys (word-based patterns).
 *          Most powerful routing mechanism. Supersets direct exchange.
 *
 * ROUTING KEY FORMAT:  words separated by dots  →  "payment.india.error"
 *
 * BINDING PATTERN WILDCARDS:
 *  *  = exactly ONE word     →  "payment.*.error" matches "payment.india.error"
 *                                                   NOT "payment.error"
 *  #  = ZERO or more words   →  "payment.#"       matches "payment.india.error"
 *                                                   AND "payment"
 *
 * INTERVIEW TRICK QUESTIONS:
 *  Q: Does "payment.#" match "payment"?      A: YES  (# can be zero words)
 *  Q: Does "payment.*" match "payment"?      A: NO   (* must be exactly one word)
 *  Q: Does "#" match everything?             A: YES  (becomes a fanout)
 *  Q: Direct exchange is a special case of topic exchange. Why?
 *     A: If you use no wildcards, topic behaves exactly like direct.
 *
 * HOW TO RUN:
 *   Terminal 1: node consumer.js "payment.#"           (all payment events)
 *   Terminal 2: node consumer.js "*.india.*"           (all india events any domain)
 *   Terminal 3: node consumer.js "*.*.error"           (all errors any domain+region)
 *   Terminal 4: node consumer.js "#"                   (everything)
 *   Terminal 5: node producer.js
 */

const { getChannel } = require("../shared/connection");

const EXCHANGE = "app_events";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: false });

  const events = [
    { key: "payment.india.success",   data: { amount: 5000, userId: "u1" } },
    { key: "payment.india.error",     data: { reason: "insufficient funds" } },
    { key: "payment.usa.success",     data: { amount: 200,  userId: "u2" } },
    { key: "auth.india.error",        data: { reason: "wrong password" } },
    { key: "auth.india.success",      data: { userId: "u3" } },
    { key: "order.usa.created",       data: { orderId: "o99" } },
    { key: "notification.india.sent", data: { template: "welcome" } },
  ];

  for (const event of events) {
    channel.publish(EXCHANGE, event.key, Buffer.from(JSON.stringify(event.data)));
    console.log(`[producer] Published → key: "${event.key}"`);
  }

  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
