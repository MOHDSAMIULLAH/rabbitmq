/**
 * CONCEPT 06 — Headers Exchange (Consumer)
 * ─────────────────────────────────────────────────────────────────────────────
 * Usage:
 *   node consumer.js pdf  high   → receives pdf AND high priority (x-match: all)
 *   node consumer.js xml  any    → receives anything with format=xml (x-match: any)
 *   node consumer.js high any    → receives anything with priority=high (x-match: any)
 *
 * Arg 1 = format OR priority value, Arg 2 = "all" | "any" | a second header value
 * (Simplified demo — extend binding logic for real use)
 */

const { getChannel } = require("../shared/connection");

const EXCHANGE = "reports_headers";

async function main() {
  const { channel } = await getChannel();

  const [filterValue, matchMode] = process.argv.slice(2);
  if (!filterValue) {
    console.error("Usage: node consumer.js <format|priority> <all|any>");
    process.exit(1);
  }

  await channel.assertExchange(EXCHANGE, "headers", { durable: false });
  const { queue } = await channel.assertQueue("", { exclusive: true });

  let bindArgs;

  if (matchMode === "any") {
    // x-match: any → deliver if ANY header matches
    bindArgs = {
      "x-match": "any",
      format:    filterValue,
      priority:  filterValue,
    };
  } else {
    // x-match: all → deliver only if ALL headers match
    bindArgs = {
      "x-match": "all",
      format:    filterValue,
      priority:  "high",  // also requires high priority
    };
  }

  await channel.bindQueue(queue, EXCHANGE, "", bindArgs);

  console.log(
    `[consumer] Bound with headers:`, bindArgs,
    `\nWaiting for matching reports …\n`
  );

  channel.consume(
    queue,
    (msg) => {
      if (!msg) return;
      const report = JSON.parse(msg.content.toString());
      const headers = msg.properties.headers;
      console.log(`[consumer] Received: "${report.name}"`, `| headers:`, headers);
    },
    { noAck: true }
  );
}

main().catch(console.error);
