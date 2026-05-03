/**
 * CONCEPT 08 — Message TTL Consumer (+ expired session handler)
 */

const { getChannel } = require("../shared/connection");

const TTL_QUEUE    = "sessions_queue";
const DLX_EXCHANGE = "sessions_dlx";
const DLQ_NAME     = "expired_sessions";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(DLX_EXCHANGE, "direct", { durable: true });
  await channel.assertQueue(DLQ_NAME, { durable: true });
  await channel.bindQueue(DLQ_NAME, DLX_EXCHANGE, "expired");

  await channel.assertQueue(TTL_QUEUE, {
    durable: true,
    arguments: {
      "x-message-ttl":             5000,
      "x-dead-letter-exchange":    DLX_EXCHANGE,
      "x-dead-letter-routing-key": "expired",
    },
  });

  console.log("[consumer] Listening on sessions_queue (consume before TTL expires!)…");
  console.log("[consumer] Also listening on expired_sessions (DLQ)…\n");

  // Main queue consumer
  channel.consume(TTL_QUEUE, (msg) => {
    if (!msg) return;
    const session = JSON.parse(msg.content.toString());
    console.log(`[consumer] Active session: ${session.sessionId} | ${session.action} for user ${session.userId}`);
    channel.ack(msg);
  });

  // DLQ consumer — handles expired sessions
  channel.consume(DLQ_NAME, (msg) => {
    if (!msg) return;
    const session = JSON.parse(msg.content.toString());
    const xDeath = msg.properties.headers["x-death"]?.[0];
    console.log(
      `[DLQ] EXPIRED session ${session.sessionId} | reason: ${xDeath?.reason} | action: ${session.action}`
    );
    // Real-world: invalidate session in DB, log security event
    channel.ack(msg);
  });
}

main().catch(console.error);
