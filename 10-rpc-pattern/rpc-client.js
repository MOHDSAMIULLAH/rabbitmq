/**
 * CONCEPT 10 — RPC Pattern (RPC Client)
 * ─────────────────────────────────────────────────────────────────────────────
 * Sends Fibonacci computation requests and awaits responses.
 * Handles multiple in-flight requests with correlationId matching.
 */

const { getChannel } = require("../shared/connection");
const { v4: uuidv4 }  = require("uuid");

const RPC_QUEUE = "rpc_fibonacci";

async function callFibonacci(channel, callbackQueue, n) {
  return new Promise((resolve) => {
    const correlationId = uuidv4();

    // Listen on callback queue; resolve when our correlationId matches
    const consumerTag = { tag: null };

    channel.consume(
      callbackQueue,
      (msg) => {
        if (!msg) return;
        if (msg.properties.correlationId === correlationId) {
          const result = parseInt(msg.content.toString());
          resolve(result);
          // Cancel this consumer after getting our response
          channel.cancel(consumerTag.tag);
        }
      },
      { noAck: true }
    ).then(({ consumerTag: tag }) => {
      consumerTag.tag = tag;
    });

    // Send the RPC request
    channel.sendToQueue(
      RPC_QUEUE,
      Buffer.from(String(n)),
      {
        correlationId, // unique ID for this specific request
        replyTo: callbackQueue, // where to send the response
      }
    );

    console.log(`[rpc-client] Requested fib(${n}) | correlationId: ${correlationId.slice(0, 8)}…`);
  });
}

async function main() {
  const { channel } = await getChannel();

  // Create a single exclusive callback queue for ALL our RPC responses
  const { queue: callbackQueue } = await channel.assertQueue("", {
    exclusive: true,
  });

  console.log(`[rpc-client] Callback queue: "${callbackQueue}"\n`);

  // Fire multiple RPC calls
  const requests = [5, 10, 15, 20, 30];

  for (const n of requests) {
    const start = Date.now();
    const result = await callFibonacci(channel, callbackQueue, n);
    const elapsed = Date.now() - start;
    console.log(`[rpc-client] fib(${n}) = ${result}  (${elapsed}ms)\n`);
  }

  process.exit(0);
}

main().catch(console.error);
