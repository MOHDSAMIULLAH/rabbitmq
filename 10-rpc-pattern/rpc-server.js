/**
 * CONCEPT 10 — RPC Pattern (RPC Server)
 * ─────────────────────────────────────────────────────────────────────────────
 * Pattern: Client sends a REQUEST and WAITS for a RESPONSE.
 *          Turns async messaging into synchronous-looking request/reply.
 *
 * HOW IT WORKS:
 *  1. Client creates a private "callback queue" for the reply
 *  2. Client sends message with:
 *     • replyTo:       the callback queue name
 *     • correlationId: a unique ID to match response to request
 *  3. Server processes and publishes response to replyTo queue
 *  4. Client listens on callback queue, matches correlationId
 *
 * INTERVIEW Q: Why do we need correlationId?
 * Answer: Multiple RPC calls may be in-flight simultaneously. The client
 *         matches the response to the correct pending call via correlationId.
 *         Without it, responses would be mismatched to wrong requests.
 *
 * INTERVIEW Q: What are the downsides of RPC over message queues?
 * Answer:
 *  • Adds latency compared to direct HTTP calls
 *  • Client blocks waiting for response (reduces throughput)
 *  • Harder to debug (messages flow through broker)
 *  Better alternative: async pattern with callbacks/webhooks unless you
 *  specifically need queue durability + decoupling WITH response.
 *
 * HOW TO RUN:
 *   Terminal 1: node rpc-server.js     (Fibonacci calculator service)
 *   Terminal 2: node rpc-client.js     (sends RPC requests)
 */

const { getChannel } = require("../shared/connection");

const RPC_QUEUE = "rpc_fibonacci";

// Recursive fibonacci (intentionally slow for large n — shows async nature)
function fibonacci(n) {
  if (n <= 1) return n;
  return fibonacci(n - 1) + fibonacci(n - 2);
}

async function main() {
  const { channel } = await getChannel();

  await channel.assertQueue(RPC_QUEUE, { durable: false });
  channel.prefetch(1); // process one RPC at a time

  console.log(`[rpc-server] Fibonacci service ready on queue "${RPC_QUEUE}" …\n`);

  channel.consume(RPC_QUEUE, (msg) => {
    if (!msg) return;

    const n = parseInt(msg.content.toString());
    console.log(`[rpc-server] Request received: fib(${n})`);

    const result = fibonacci(n);

    // Send response back to the client's callback queue
    channel.sendToQueue(
      msg.properties.replyTo,       // dynamic queue name from request
      Buffer.from(String(result)),
      {
        correlationId: msg.properties.correlationId, // echo back the same ID
      }
    );

    channel.ack(msg);
    console.log(`[rpc-server] Response sent: fib(${n}) = ${result}`);
  });
}

main().catch(console.error);
