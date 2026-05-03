/**
 * CONCEPT 04 — Direct Exchange (Producer)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: Route messages to SPECIFIC queues based on an exact routing key.
 *          Perfect for severity-based log routing (info/warning/error).
 *
 * KEY CONCEPTS:
 *  • Direct exchange  → matches routing key EXACTLY to binding key
 *  • One exchange     → multiple queues bound with different keys
 *  • Same key         → multiple queues can share one binding key (multicast)
 *
 * EXCHANGE TYPES COMPARISON (must know for interviews):
 *  ┌──────────┬──────────────────────────────────────────────────────────────┐
 *  │ fanout   │ ignores routing key, sends to ALL bound queues               │
 *  │ direct   │ exact match of routing key                                   │
 *  │ topic    │ wildcard match: * (one word), # (zero or more words)         │
 *  │ headers  │ matches on message headers (key-value pairs), ignores rk     │
 *  └──────────┴──────────────────────────────────────────────────────────────┘
 *
 * HOW TO RUN:
 *   Terminal 1: node consumer.js error           (only errors)
 *   Terminal 2: node consumer.js info warning    (info + warnings)
 *   Terminal 3: node producer.js
 */

const { getChannel } = require("../shared/connection");

const EXCHANGE = "logs_direct";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "direct", { durable: false });

  const logs = [
    { severity: "info",    message: "Server started on port 3000" },
    { severity: "warning", message: "Memory usage above 80%" },
    { severity: "error",   message: "Database connection failed!" },
    { severity: "info",    message: "User u001 logged in" },
    { severity: "error",   message: "Payment gateway timeout" },
    { severity: "warning", message: "Slow query detected: 3.2s" },
  ];

  for (const log of logs) {
    const payload = JSON.stringify(log);
    // routingKey = severity level → broker routes to matching bound queue
    channel.publish(EXCHANGE, log.severity, Buffer.from(payload));
    console.log(`[producer] [${log.severity.toUpperCase()}] ${log.message}`);
  }

  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
