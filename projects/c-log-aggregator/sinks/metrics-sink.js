/**
 * PROJECT C — Metrics Sink (aggregates log counts for monitoring dashboard)
 * Subscribes to: "log.#" (all logs)
 * Prints a summary every 5 seconds — like a mini Datadog/Grafana
 */

const { getChannel } = require("../../../shared/connection");

const EXCHANGE = "logs_topic";

const counts = {};

function increment(service, level) {
  if (!counts[service]) counts[service] = {};
  counts[service][level] = (counts[service][level] || 0) + 1;
}

function printMetrics() {
  console.clear();
  console.log("╔═══════════════════════════════════════╗");
  console.log("║        LOG METRICS DASHBOARD           ║");
  console.log(`╠═══════════════════════════════════════╣`);
  console.log(`║  Last updated: ${new Date().toLocaleTimeString().padEnd(23)}║`);
  console.log("╠══════════╦═══════╦═════════╦══════════╣");
  console.log("║ Service  ║ INFO  ║ WARNING ║  ERROR   ║");
  console.log("╠══════════╬═══════╬═════════╬══════════╣");

  for (const [service, levels] of Object.entries(counts)) {
    const info    = String(levels.info    || 0).padEnd(5);
    const warning = String(levels.warning || 0).padEnd(7);
    const error   = String(levels.error   || 0).padEnd(8);
    console.log(`║ ${service.padEnd(8)} ║ ${info} ║ ${warning} ║ ${error} ║`);
  }

  console.log("╚══════════╩═══════╩═════════╩══════════╝\n");
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("", { exclusive: true });
  await channel.bindQueue(queue, EXCHANGE, "log.#");

  console.log("[metrics-sink] Collecting metrics …\n");

  channel.consume(queue, (msg) => {
    if (!msg) return;
    const log = JSON.parse(msg.content.toString());
    increment(log.service, log.level);
  }, { noAck: true });

  // Print metrics table every 3 seconds
  setInterval(printMetrics, 3000);
}

main().catch(console.error);
