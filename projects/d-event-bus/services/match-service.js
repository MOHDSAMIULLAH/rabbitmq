/**
 * PROJECT D — Match Service
 * Reacts to: user.registered, user.subscription.upgraded
 * Publishes: match.suggestions.generated
 *
 * Demonstrates: A service subscribing to multiple event types from the bus.
 */

const { getChannel } = require("../../../shared/connection");

const BUS_EXCHANGE = "paaknikah_events";

// Idempotency store (in production: Redis SET with TTL)
const processedEvents = new Set();

function isAlreadyProcessed(eventId) {
  if (processedEvents.has(eventId)) return true;
  processedEvents.add(eventId);
  return false;
}

async function handleUserRegistered(event, channel) {
  const { userId, name, city, gender, plan } = event.payload;
  console.log(`[match-service] New user: ${name} (${userId}) from ${city}`);

  // Simulate finding matches
  const matches = [
    { matchId: "p100", name: "Fatima Ali",     score: 0.92 },
    { matchId: "p101", name: "Aisha Rahman",   score: 0.87 },
    { matchId: "p102", name: "Maryam Sheikh",  score: 0.84 },
  ];

  console.log(`[match-service] Generated ${matches.length} matches for ${userId}`);

  channel.publish(
    BUS_EXCHANGE,
    "match.suggestions.generated",
    Buffer.from(JSON.stringify({
      eventId:   `evt-${Date.now()}`,
      type:      "match.suggestions.generated",
      timestamp: new Date().toISOString(),
      payload:   { userId, matches },
    })),
    { persistent: true }
  );
}

async function handleSubscriptionUpgraded(event, channel) {
  const { userId, toPlan } = event.payload;
  console.log(`[match-service] User ${userId} upgraded to ${toPlan} — unlocking premium matches`);
  // In real app: run premium matching algorithm, expand filters
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(BUS_EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("match_service_queue", { durable: true });

  // Subscribe to multiple event types
  await channel.bindQueue(queue, BUS_EXCHANGE, "user.registered");
  await channel.bindQueue(queue, BUS_EXCHANGE, "user.subscription.upgraded");

  channel.prefetch(5);
  console.log("[match-service] Listening for user events …\n");

  channel.consume(queue, async (msg) => {
    if (!msg) return;

    const event = JSON.parse(msg.content.toString());

    // Idempotency check — skip if already processed (network retry / redelivery)
    if (isAlreadyProcessed(event.eventId)) {
      console.log(`[match-service] Skipping duplicate event: ${event.eventId}`);
      channel.ack(msg);
      return;
    }

    try {
      if (event.type === "user.registered")              await handleUserRegistered(event, channel);
      if (event.type === "user.subscription.upgraded")  await handleSubscriptionUpgraded(event, channel);
      channel.ack(msg);
    } catch (err) {
      console.error(`[match-service] Error processing ${event.type}:`, err.message);
      channel.nack(msg, false, true);
    }
  });
}

main().catch(console.error);
