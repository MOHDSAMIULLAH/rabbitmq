/**
 * PROJECT D — Analytics Service
 * Subscribes to: ALL events (tracks KPIs for business dashboard)
 * Demonstrates: A single consumer that builds aggregated metrics from event stream.
 */

const { getChannel } = require("../../../shared/connection");

const BUS_EXCHANGE = "paaknikah_events";

// In-memory metrics store (production: InfluxDB / TimescaleDB / BigQuery)
const metrics = {
  totalEvents:       0,
  usersRegistered:   0,
  matchesSent:       0,
  matchesAccepted:   0,
  messagesSent:      0,
  subscriptions:     0,
  profileViews:      0,
  acceptanceRate:    0,
  eventsByType:      {},
};

function updateMetrics(event) {
  metrics.totalEvents++;
  metrics.eventsByType[event.type] = (metrics.eventsByType[event.type] || 0) + 1;

  switch (event.type) {
    case "user.registered":              metrics.usersRegistered++; break;
    case "match.request.sent":           metrics.matchesSent++; break;
    case "match.request.accepted":       metrics.matchesAccepted++; break;
    case "chat.message.sent":            metrics.messagesSent++; break;
    case "user.subscription.upgraded":   metrics.subscriptions++; break;
    case "user.profile.viewed":          metrics.profileViews++; break;
  }

  if (metrics.matchesSent > 0) {
    metrics.acceptanceRate = ((metrics.matchesAccepted / metrics.matchesSent) * 100).toFixed(1);
  }
}

function printDashboard() {
  console.log("\n📊 ANALYTICS DASHBOARD");
  console.log("─".repeat(40));
  console.log(`  Total Events       : ${metrics.totalEvents}`);
  console.log(`  Users Registered   : ${metrics.usersRegistered}`);
  console.log(`  Match Requests     : ${metrics.matchesSent}`);
  console.log(`  Matches Accepted   : ${metrics.matchesAccepted}`);
  console.log(`  Acceptance Rate    : ${metrics.acceptanceRate}%`);
  console.log(`  Messages Sent      : ${metrics.messagesSent}`);
  console.log(`  Subscriptions      : ${metrics.subscriptions}`);
  console.log(`  Profile Views      : ${metrics.profileViews}`);
  console.log("─".repeat(40));
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(BUS_EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("analytics_service_queue", { durable: true });
  await channel.bindQueue(queue, BUS_EXCHANGE, "#");

  channel.prefetch(20);
  console.log("[analytics-service] Collecting all events for metrics …\n");

  channel.consume(queue, (msg) => {
    if (!msg) return;
    const event = JSON.parse(msg.content.toString());
    updateMetrics(event);
    console.log(`[analytics] Processed: ${event.type}`);
    channel.ack(msg);
  });

  // Print dashboard every 5 seconds
  setInterval(printDashboard, 5000);
}

main().catch(console.error);
