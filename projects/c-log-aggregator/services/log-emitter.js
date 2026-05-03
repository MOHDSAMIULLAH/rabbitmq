/**
 * PROJECT C — Log Emitter (simulates 3 microservices emitting logs)
 * Routing key format: "log.<service>.<level>"
 * Examples: "log.auth.error", "log.payment.info", "log.api.warning"
 */

const { getChannel } = require("../../shared/connection");

const EXCHANGE = "logs_topic";

function makeLog(service, level, message, data = {}) {
  return {
    service,
    level,
    message,
    data,
    timestamp:  new Date().toISOString(),
    hostname:   `${service}-pod-1`,
    traceId:    Math.random().toString(36).slice(2, 10),
  };
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  const logs = [
    makeLog("auth",    "info",    "User login successful",          { userId: "u001", ip: "192.168.1.1" }),
    makeLog("auth",    "warning", "Failed login attempt",           { userId: "u002", attempts: 3 }),
    makeLog("auth",    "error",   "JWT secret rotation failed",     { error: "Key not found" }),
    makeLog("payment", "info",    "Payment processed",              { txId: "T001", amount: 5000 }),
    makeLog("payment", "error",   "Payment gateway timeout",        { gateway: "Razorpay", timeout: "30s" }),
    makeLog("payment", "error",   "Fraud score exceeded threshold", { userId: "u099", score: 0.95 }),
    makeLog("api",     "info",    "GET /profiles 200 OK",           { duration: "45ms", userId: "u003" }),
    makeLog("api",     "info",    "POST /matches 201 Created",      { duration: "123ms" }),
    makeLog("api",     "warning", "Slow query detected",            { query: "getProfiles", duration: "3200ms" }),
    makeLog("api",     "error",   "Unhandled exception in route",   { route: "/chat", error: "DB timeout" }),
    makeLog("auth",    "info",    "Password reset completed",       { userId: "u004" }),
    makeLog("payment", "info",    "Subscription renewed",           { userId: "u005", plan: "premium" }),
  ];

  for (const log of logs) {
    const routingKey = `log.${log.service}.${log.level}`;
    channel.publish(
      EXCHANGE,
      routingKey,
      Buffer.from(JSON.stringify(log)),
      { persistent: false } // logs don't need durability (high volume)
    );
    console.log(`[emitter] Published [${routingKey}]: ${log.message}`);
    await new Promise((r) => setTimeout(r, 100)); // slight delay for readability
  }

  setTimeout(() => process.exit(0), 500);
}

main().catch(console.error);
