import { Kafka } from "kafkajs";

async function bootstrap() {
  const kafka = new Kafka({
    brokers: [process.env.KAFKA_BROKER || "kafka:9092"],
  });

  const consumer = kafka.consumer({ groupId: "blacklist-group" });
  const producer = kafka.producer();

  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({
    topic: "risk.checked",
    fromBeginning: false,
  });

  console.log("Blacklist service subscribed to risk.checked");

  await consumer.run({
    eachMessage: async ({ message }: any) => {
      const payload = JSON.parse(message.value!.toString());
      const replyTo = message.headers?.["reply-to"]?.toString();

      console.log("Blacklist received risk.checked:", payload.applicationId);

      const blacklisted = payload.userId === "bad-user";

      const result = {
        applicationId: payload.applicationId,
        userId: payload.userId,
        blacklisted,
        checkedAt: new Date().toISOString(),
      };

      // Send result back to saga via reply-to topic (last step, no forwarding needed)
      if (replyTo) {
        await producer.send({
          topic: replyTo,
          messages: [{ key: payload.applicationId, value: JSON.stringify(result) }],
        });
      }

      // Also emit to blacklist.checked for audit/other consumers
      await producer.send({
        topic: "blacklist.checked",
        messages: [{
          key: payload.applicationId,
          value: JSON.stringify(result),
        }],
      });

      console.log("Blacklist emitted blacklist.checked for", payload.applicationId, "blacklisted=", blacklisted);
    },
  });
}

bootstrap().catch((err) => {
  console.error("Blacklist service failed", err);
  process.exit(1);
});