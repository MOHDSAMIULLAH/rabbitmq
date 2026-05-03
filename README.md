# RabbitMQ Mastery — From Zero to Interview-Ready

> **Goal:** Complete hands-on curriculum + 4 real-world projects to crack any RabbitMQ interview coding round.

---

## Quick Start

```bash
# 1. Install RabbitMQ (one-time)
docker run -d --name rabbitmq \
  -p 5672:5672 -p 15672:15672 \
  rabbitmq:3-management
# Management UI: http://localhost:15672  (guest/guest)

# 2. Install Node dependencies
cd rabbitmq && npm install

# 3. Run any example
node 01-hello-world/consumer.js
node 01-hello-world/producer.js
```

---

## Curriculum Map

```
rabbitmq/
├── shared/
│   └── connection.js          ← reusable amqplib connection factory
│
├── 01-hello-world/            ← Queue, Producer, Consumer basics
├── 02-work-queue/             ← Competing consumers, prefetch, manual ack
├── 03-fanout-pubsub/          ← Fanout exchange, broadcast, temp queues
├── 04-direct-exchange/        ← Direct exchange, exact routing key
├── 05-topic-exchange/         ← Wildcard routing (* and #)
├── 06-headers-exchange/       ← Header-based routing (x-match: all/any)
├── 07-dead-letter-queue/      ← DLX, DLQ, rejection handling
├── 08-message-ttl/            ← TTL, per-message expiry, auto-expiry to DLQ
├── 09-priority-queue/         ← x-max-priority, fair dispatch
├── 10-rpc-pattern/            ← correlationId, replyTo, callback queue
├── 11-publisher-confirms/     ← 3 confirm strategies, reliable publishing
├── 12-delayed-messages/       ← Scheduled jobs via TTL + DLX
│
└── projects/
    ├── a-email-notification/  ← Priority + DLQ + retry + multi-channel
    ├── b-order-pipeline/      ← Saga pattern, topic pipeline, compensation
    ├── c-log-aggregator/      ← Multiple sinks, metrics dashboard
    └── d-event-bus/           ← Full event-driven microservices, idempotency
```

---

## Learning Path

| # | Concept | Key Interview Topics |
|---|---------|----------------------|
| 01 | Hello World | Queue, assertQueue idempotency, Buffer |
| 02 | Work Queue | prefetch, manual ack/nack, durable, persistent |
| 03 | Fanout Pub-Sub | exchanges, bindings, exclusive temp queues |
| 04 | Direct Exchange | exact routing key, multi-binding |
| 05 | Topic Exchange | `*` vs `#` wildcards, pattern matching |
| 06 | Headers Exchange | x-match: all/any, when to use over topic |
| 07 | Dead Letter Queue | x-dead-letter-exchange, rejection, x-death headers |
| 08 | Message TTL | x-message-ttl, per-message expiration (string!) |
| 09 | Priority Queue | x-max-priority, backpressure requirement |
| 10 | RPC Pattern | correlationId, replyTo, in-flight matching |
| 11 | Publisher Confirms | confirmChannel, waitForConfirms, ack/nack events |
| 12 | Delayed Messages | TTL+DLX trick, head-of-queue limitation |

---

## Top 25 Interview Questions & Answers

### FUNDAMENTALS

**Q1. What is RabbitMQ and why use it?**
RabbitMQ is a message broker implementing AMQP. Use it to decouple services, handle traffic spikes via queuing, ensure reliable delivery, and enable async processing. Producers don't need to know about consumers.

**Q2. What is AMQP?**
Advanced Message Queuing Protocol — the open wire protocol RabbitMQ uses. Defines exchanges, queues, bindings, and message properties.

**Q3. What are the 4 exchange types?**
- **fanout** — broadcasts to ALL bound queues (ignores routing key)
- **direct** — exact match on routing key
- **topic** — wildcard match (`*` = one word, `#` = zero or more words)
- **headers** — matches on message header key-value pairs, ignores routing key

**Q4. What is the difference between durable and persistent?**
- `durable: true` on a **queue** → queue survives broker restart
- `persistent: true` on a **message** → message survives broker restart
- You need BOTH for full durability. A persistent message in a non-durable queue is lost on restart.

**Q5. What is prefetch / QoS?**
`channel.prefetch(N)` limits how many unacked messages a consumer can hold at once. Without it, RabbitMQ dumps all queued messages to the first consumer. With `prefetch(1)`, slow workers get fewer tasks — fair dispatch.

---

### ACK / NACK

**Q6. What is manual ACK and why is it important?**
By default (`noAck: true`), messages are removed from the queue the moment they're delivered. With manual ACK, the message stays in the queue until the consumer explicitly calls `channel.ack(msg)`. If the consumer crashes without acking, RabbitMQ re-queues the message for another consumer — **no data loss**.

**Q7. What is the difference between nack with requeue=true vs false?**
- `nack(msg, false, true)` → put message back in queue for retry
- `nack(msg, false, false)` → drop message OR route to DLQ (if configured)
- `nack(msg, true, ...)` → batch nack all unacked messages up to this one

**Q8. What happens if a consumer crashes without acking?**
RabbitMQ detects the TCP connection drop. All unacked messages from that consumer are re-queued and delivered to another available consumer. This is the main reason to use manual ACK for anything important.

---

### DEAD LETTER QUEUE

**Q9. What is a Dead Letter Exchange (DLX)?**
When a message "dies" (rejected with no-requeue, TTL expires, or queue length exceeded), RabbitMQ routes it to the configured DLX instead of dropping it. From the DLX, it lands in a Dead Letter Queue for inspection, alerting, or retry.

**Q10. What are the 3 ways a message becomes dead?**
1. Consumer calls `nack(msg, false, false)` — explicitly rejected, no requeue
2. Message TTL expires before a consumer reads it
3. Queue length limit (`x-max-length`) is exceeded — oldest messages die

**Q11. What information is in the x-death header?**
RabbitMQ adds an `x-death` header to dead-lettered messages containing: `count` (how many times), `reason` (rejected/expired/maxlen), `queue` (source queue), `time`, `exchange`, `routing-keys`.

---

### TTL & DELAY

**Q12. How do you set TTL on messages?**
Two ways:
1. Queue-level: `x-message-ttl: 5000` in `assertQueue` arguments (applies to all messages in that queue)
2. Per-message: `expiration: "5000"` in `sendToQueue` options — **must be a string!**
Whichever fires first wins.

**Q13. How do you implement a delayed/scheduled job queue WITHOUT a plugin?**
TTL + DLX trick:
1. Create a "waiting room" queue with TTL but **no consumer** and a DLX pointing to your work queue.
2. Publish job with `expiration = delayMs` (string).
3. After delay, message expires → goes via DLX → lands in work queue → worker processes it.
Limitation: RabbitMQ only checks head-of-queue for expiry. For precise delays, use `rabbitmq_delayed_message_exchange` plugin.

---

### RELIABILITY

**Q14. What is Publisher Confirms?**
A channel mode where the broker sends an ACK/NACK back to the producer after safely storing each message. Use `createConfirmChannel()` instead of `createChannel()`. Three strategies:
1. `waitForConfirms()` per message (slowest, simplest)
2. Batch `waitForConfirms()` every N messages
3. Async `channel.on('ack'/'nack')` events (fastest)

**Q15. How do you guarantee at-least-once delivery end-to-end?**
Producer side: publisher confirms + retry on NACK.
Consumer side: manual ACK, only ack after processing completes.
Together: every message is confirmed stored + confirmed processed.
Trade-off: may process duplicates — handle with idempotency keys.

**Q16. What is idempotency in messaging and how do you implement it?**
Processing the same message twice produces the same result. Implement by: assigning a unique `messageId` to each message, checking it against a seen-IDs store (Redis SET, DB unique constraint) before processing. If already seen → ack and skip.

---

### PATTERNS

**Q17. Explain the RPC pattern over RabbitMQ.**
1. Client creates a temporary exclusive callback queue.
2. Publishes request to RPC queue with `replyTo=callbackQueue` and a unique `correlationId`.
3. Server processes, publishes response to `replyTo` queue with same `correlationId`.
4. Client matches incoming response to its pending promise via `correlationId`.

**Q18. What is the Saga pattern?**
A way to manage distributed transactions without distributed locks. Each step publishes an event on success. If a step fails, it publishes a compensation event that undoes previous steps. Two styles:
- **Choreography**: services react to each other's events (decentralized)
- **Orchestration**: a central saga orchestrator commands each step

**Q19. Work Queue vs Pub-Sub — when to use which?**
- Work Queue: task must be done EXACTLY ONCE (competing consumers share load)
- Pub-Sub: event must reach EVERY interested party (fanout, each gets own copy)
Examples: Work Queue = image resize jobs. Pub-Sub = user registered event (email + push + analytics all need it).

---

### ADVANCED / GOTCHAS

**Q20. Does x-max-priority work if the consumer is faster than the producer?**
NO. Priority only matters when messages are backlogged in the queue. If the consumer processes each message before the next arrives, they're consumed in FIFO order regardless of priority. Always demo priority by filling the queue BEFORE starting the consumer.

**Q21. What happens if you don't call assertQueue on both producer and consumer?**
If the queue doesn't exist when the producer tries to publish, the message is silently dropped (for the default exchange). `assertQueue` is idempotent — safe to call from both sides. Best practice: always declare queues in both producer and consumer.

**Q22. What is a binding and what is a routing key?**
Binding = the link between an exchange and a queue, created with `bindQueue(queue, exchange, bindingKey)`.
Routing key = the label on a message set by the producer at publish time.
The exchange compares the message's routing key against all binding keys to decide which queues receive the message.

**Q23. Can one queue be bound to multiple exchanges? Can one exchange send to multiple queues?**
Yes to both. An exchange can route to N queues (each with its own binding). A queue can be bound to N exchanges. This gives you very flexible routing topologies.

**Q24. What is the default exchange?**
Every queue is automatically bound to the default (nameless) exchange with a routing key equal to the queue name. `sendToQueue(queueName, ...)` is sugar for `publish("", queueName, ...)`. You cannot delete or modify the default exchange.

**Q25. RabbitMQ vs Kafka — when to choose which?**
| | RabbitMQ | Kafka |
|---|---|---|
| Model | Push-based, broker routes messages | Pull-based, consumers read from log |
| Delivery | Once (acked messages deleted) | Replay (log retained, any offset) |
| Ordering | Per-queue FIFO | Per-partition strict ordering |
| Throughput | Medium (100K msg/s) | Very high (millions/s) |
| Use case | Task queues, RPC, routing, workflows | Event streaming, audit log, analytics |
**Choose RabbitMQ** for: complex routing, RPC, work queues, fine-grained ack control.
**Choose Kafka** for: event sourcing, high-volume streams, replay, audit trail.

---

## How to Run Each Project

### Core Concepts
```bash
# Always: consumer FIRST, then producer
node 01-hello-world/consumer.js &  node 01-hello-world/producer.js
node 02-work-queue/worker.js &  node 02-work-queue/worker.js &  node 02-work-queue/producer.js
node 03-fanout-pubsub/subscriber.js email &  node 03-fanout-pubsub/subscriber.js sms &  node 03-fanout-pubsub/publisher.js
node 04-direct-exchange/consumer.js error &  node 04-direct-exchange/producer.js
node 05-topic-exchange/consumer.js "payment.#" &  node 05-topic-exchange/producer.js
node 07-dead-letter-queue/dlq-consumer.js &  node 07-dead-letter-queue/consumer.js &  node 07-dead-letter-queue/producer.js
node 09-priority-queue/producer.js  # fill queue first!
node 09-priority-queue/consumer.js  # then drain — see priority order
node 10-rpc-pattern/rpc-server.js &  node 10-rpc-pattern/rpc-client.js
node 11-publisher-confirms/producer.js
```

### Projects
```bash
# Project A — Email Notifications
node projects/a-email-notification/email-worker.js &
node projects/a-email-notification/sms-worker.js &
node projects/a-email-notification/sender.js

# Project B — Order Pipeline (Saga)
node projects/b-order-pipeline/services/validation-service.js &
node projects/b-order-pipeline/services/payment-service.js &
node projects/b-order-pipeline/services/inventory-service.js &
node projects/b-order-pipeline/services/shipping-service.js &
node projects/b-order-pipeline/order-api.js

# Project C — Log Aggregator
node projects/c-log-aggregator/sinks/console-sink.js &
node projects/c-log-aggregator/sinks/alert-sink.js &
node projects/c-log-aggregator/sinks/metrics-sink.js &
node projects/c-log-aggregator/services/log-emitter.js

# Project D — Microservices Event Bus
node projects/d-event-bus/services/match-service.js &
node projects/d-event-bus/services/chat-service.js &
node projects/d-event-bus/services/notification-service.js &
node projects/d-event-bus/services/analytics-service.js &
node projects/d-event-bus/event-bus.js
```

---

## Key Properties Cheatsheet

```js
// assertQueue options
channel.assertQueue("my_queue", {
  durable:   true,          // survives broker restart
  exclusive: true,          // only this connection; auto-delete on disconnect
  autoDelete: true,         // delete when last consumer unsubscribes
  arguments: {
    "x-message-ttl":             5000,   // ms; all messages expire after this
    "x-dead-letter-exchange":    "dlx",  // where dead messages go
    "x-dead-letter-routing-key": "dead", // routing key for DLX
    "x-max-priority":            10,     // enable priority queue (0–10)
    "x-max-length":              1000,   // max messages; overflow → dead
    "x-queue-type":              "quorum", // quorum queue (HA, production)
  }
})

// sendToQueue / publish options
channel.sendToQueue("q", Buffer.from("msg"), {
  persistent:    true,       // message survives broker restart
  expiration:    "5000",     // per-message TTL in ms — MUST BE STRING
  priority:      5,          // 0–x-max-priority
  correlationId: "abc-123",  // for RPC pattern
  replyTo:       "callback_q", // for RPC pattern
  messageId:     "uuid",     // idempotency key
  headers:       { format: "pdf" }, // for headers exchange
})
```
