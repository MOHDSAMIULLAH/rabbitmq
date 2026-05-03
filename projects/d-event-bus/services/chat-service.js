/**
 * PROJECT D — Chat Service
 * Reacts to: match.request.accepted  → creates a chat room
 * Reacts to: chat.message.sent       → updates last-seen
 */

const { getChannel } = require("../../../shared/connection");

const BUS_EXCHANGE = "paaknikah_events";

async function main() {
  const { channel } = await getChannel();

  await channel.assertExchange(BUS_EXCHANGE, "topic", { durable: true });

  const { queue } = await channel.assertQueue("chat_service_queue", { durable: true });
  await channel.bindQueue(queue, BUS_EXCHANGE, "match.request.accepted");
  await channel.bindQueue(queue, BUS_EXCHANGE, "chat.message.sent");

  channel.prefetch(10);
  console.log("[chat-service] Listening for match and chat events …\n");

  channel.consume(queue, async (msg) => {
    if (!msg) return;

    const event = JSON.parse(msg.content.toString());

    if (event.type === "match.request.accepted") {
      const { matchId, user1Id, user2Id } = event.payload;
      console.log(`[chat-service] ✓ Match accepted! Creating chat room`);
      console.log(`  Room ID : chat_${matchId}`);
      console.log(`  Users   : ${user1Id} ↔ ${user2Id}`);
      console.log(`  Status  : OPEN\n`);
      // Real: INSERT INTO chat_rooms (match_id, user1_id, user2_id, status)
    }

    if (event.type === "chat.message.sent") {
      const { matchId, senderId, message } = event.payload;
      console.log(`[chat-service] 💬 Message in room chat_${matchId}`);
      console.log(`  From    : ${senderId}`);
      console.log(`  Preview : "${message.slice(0, 50)}…"\n`);
      // Real: UPDATE chat_rooms SET last_message_at = NOW()
    }

    channel.ack(msg);
  });
}

main().catch(console.error);
