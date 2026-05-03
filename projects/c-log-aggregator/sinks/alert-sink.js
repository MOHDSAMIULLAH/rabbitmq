/**
 * PROJECT C — Alert Sink (only errors — triggers notifications)
 * Subscribes to: "log.*.error" (error level from ANY service)
 */

const { getChannel } = require("../../../shared/connection");

const EXCHANGE = "logs_topic";

async function sendAlert(log) {
  // In production: POST to PagerDuty/OpsGenie/Slack
  console.log("\n🚨 ALERT TRIGGERED:");
  console.log(`   Service  : ${log.service}`);
  console.log(`   Error    : ${log.message}`);
  console.log(`   TraceID  : ${log.traceId}`);
  console.log(`   Data     : ${JSON.stringify(log.data)}`);
  console.log(`   Time     : ${log.timestamp}\n`);
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("alert_sink_queue", { durable: true });
  await channel.bindQueue(queue, EXCHANGE, "log.*.error");

  console.log("[alert-sink] Watching for ERROR level logs …\n");

  channel.consume(queue, async (msg) => {
    if (!msg) return;

    const log = JSON.parse(msg.content.toString());
    await sendAlert(log);
    channel.ack(msg);
  });
}

main().catch(console.error);
