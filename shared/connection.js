// Shared RabbitMQ connection + channel factory
// Every script imports this so we never repeat boilerplate.

require("dotenv").config({ path: require("path").resolve(__dirname, "../.env") });
const amqp = require("amqplib");

const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost";

/**
 * Returns { connection, channel }.
 * Caller MUST close both on shutdown.
 */
async function getChannel() {
  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createChannel();

  // Graceful shutdown on SIGINT (Ctrl+C)
  process.once("SIGINT", async () => {
    console.log("\n[rabbitmq] closing connection…");
    await channel.close();
    await connection.close();
    process.exit(0);
  });

  return { connection, channel };
}

module.exports = { getChannel };
