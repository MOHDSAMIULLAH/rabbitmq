/**
 * CONCEPT 06 — Headers Exchange (Producer)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: Route based on message HEADERS (key-value attributes), not routing key.
 *          Routing key is completely ignored.
 *
 * BINDING ARGUMENTS:
 *  x-match: "all"  → ALL specified headers must match (AND logic)
 *  x-match: "any"  → AT LEAST ONE header must match (OR logic)
 *
 * WHEN TO USE HEADERS EXCHANGE:
 *  • When routing criteria don't fit a dot-separated string
 *  • When you need AND/OR logic on multiple attributes
 *  • When messages carry rich metadata (format, version, region, priority)
 *
 * INTERVIEW Q: When would you choose headers over topic exchange?
 * Answer: When your routing logic requires matching on multiple independent
 *         attributes simultaneously (e.g., format=pdf AND priority=high),
 *         which doesn't map cleanly to a dot-separated routing key.
 *
 * HOW TO RUN:
 *   Terminal 1: node consumer.js pdf high      (pdf AND high priority)
 *   Terminal 2: node consumer.js xml any       (any xml message)
 *   Terminal 3: node producer.js
 */

const { getChannel } = require("../shared/connection");

const EXCHANGE = "reports_headers";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "headers", { durable: false });

  const reports = [
    { format: "pdf",  priority: "high",   region: "india", name: "Q1 Financial Report" },
    { format: "xml",  priority: "low",    region: "usa",   name: "Inventory Export" },
    { format: "pdf",  priority: "low",    region: "india", name: "User Analytics" },
    { format: "json", priority: "high",   region: "india", name: "Fraud Alert" },
    { format: "xml",  priority: "high",   region: "usa",   name: "Tax Filing" },
  ];

  for (const report of reports) {
    const headers = {
      format:   report.format,
      priority: report.priority,
      region:   report.region,
    };

    // Routing key "" — ignored by headers exchange
    channel.publish(
      EXCHANGE,
      "",
      Buffer.from(JSON.stringify({ name: report.name })),
      { headers }
    );

    console.log(
      `[producer] Sent: "${report.name}" | headers:`,
      `format=${report.format}, priority=${report.priority}, region=${report.region}`
    );
  }

  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
