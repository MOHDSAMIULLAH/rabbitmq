/**
 * PROJECT D — Notification Service
 * Subscribes to: ALL user + match + chat events (sends in-app + push notifications)
 */

const { getChannel } = require("../../../shared/connection");

const BUS_EXCHANGE = "paaknikah_events";

const NOTIFICATION_MAP = {
  "user.registered":              (p) => ({ to: p.userId,     msg: `Welcome to PaakNikah, ${p.name}!` }),
  "match.request.sent":           (p) => ({ to: p.receiverId, msg: `${p.senderId} sent you a connection request` }),
  "match.request.accepted":       (p) => ({ to: p.user1Id,    msg: `Your connection request was accepted! Start chatting.` }),
  "match.suggestions.generated":  (p) => ({ to: p.userId,     msg: `${p.matches.length} new profile matches found for you!` }),
  "chat.message.sent":            (p) => ({ to: p.receiverId, msg: `New message: "${p.message.slice(0, 30)}…"` }),
  "user.subscription.upgraded":   (p) => ({ to: p.userId,     msg: `Premium unlocked until ${p.validUntil}! Enjoy unlimited messaging.` }),
  "user.profile.viewed":          (p) => ({ to: p.profileId,  msg: `Someone viewed your profile!` }),
};

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(BUS_EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("notification_service_queue", { durable: true });

  // Subscribe to ALL events using wildcard
  await channel.bindQueue(queue, BUS_EXCHANGE, "#");

  channel.prefetch(10);
  console.log("[notification-service] Listening to all events …\n");

  channel.consume(queue, async (msg) => {
    if (!msg) return;

    const event = JSON.parse(msg.content.toString());
    const notifFactory = NOTIFICATION_MAP[event.type];

    if (notifFactory) {
      const { to, msg: notifMsg } = notifFactory(event.payload);
      console.log(`[notification-service] 🔔 → User ${to}`);
      console.log(`  Event   : ${event.type}`);
      console.log(`  Message : ${notifMsg}\n`);
      // Real: INSERT INTO notifications + push to socket.io / FCM
    }

    channel.ack(msg);
  });
}

main().catch(console.error);
