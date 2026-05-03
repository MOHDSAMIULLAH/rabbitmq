/**
 * PROJECT C — Console Sink (receives ALL logs and pretty-prints them)
 * Subscribes to: "log.#" (every log from every service at every level)
 */

const { getChannel } = require("../../../shared/connection");

const EXCHANGE = "logs_topic";

const LEVEL_COLORS = {
  info:    "\x1b[32m",  // green
  warning: "\x1b[33m",  // yellow
  error:   "\x1b[31m",  // red
  debug:   "\x1b[36m",  // cyan
};
const RESET = "\x1b[0m";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("", { exclusive: true });
  await channel.bindQueue(queue, EXCHANGE, "log.#");

  console.log("[console-sink] Streaming all logs …\n");

  channel.consume(queue, (msg) => {
    if (!msg) return;

    const log = JSON.parse(msg.content.toString());
    const color = LEVEL_COLORS[log.level] || "";
    const ts    = new Date(log.timestamp).toLocaleTimeString();
    const level = log.level.toUpperCase().padEnd(7);

    console.log(
      `${color}[${ts}] [${level}] [${log.service.padEnd(10)}] ${log.message}` +
      (Object.keys(log.data).length ? ` | ${JSON.stringify(log.data)}` : "") +
      RESET
    );
  }, { noAck: true });
}

main().catch(console.error);
