import { Kafka } from "kafkajs";

async function bootstrap() {
  const kafka = new Kafka({
    brokers: [process.env.KAFKA_BROKER || "kafka:9092"],
  });

  const consumer = kafka.consumer({ groupId: "credit-group" });
  const producer = kafka.producer();

  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({
    topic: "kyc.completed",
    fromBeginning: false,
  });

  console.log("Credit service subscribed to kyc.completed");

  await consumer.run({
    eachMessage: async ({ message }: any) => {
      const payload = JSON.parse(message.value!.toString());
      const replyTo = message.headers?.["reply-to"]?.toString();

      console.log("Credit received kyc.completed:", payload.applicationId);

      const score = Math.floor(Math.random() * 300) + 500; // 500-800
      const decision = score >= 650 ? "PASS" : "FAIL";

      const result = {
        applicationId: payload.applicationId,
        userId: payload.userId,
        score,
        decision,
        checkedAt: new Date().toISOString(),
      };

      // Send result back to saga via reply-to topic
      if (replyTo) {
        await producer.send({
          topic: replyTo,
          messages: [{ key: payload.applicationId, value: JSON.stringify(result) }],
        });
      }

      // Also emit to credit.checked for downstream services, forwarding reply-to header
      await producer.send({
        topic: "credit.checked",
        messages: [{
          key: payload.applicationId,
          value: JSON.stringify(result),
          headers: replyTo ? { "reply-to": replyTo } : {},
        }],
      });

      console.log("Credit emitted credit.checked for", payload.applicationId, "score=", score);
    },
  });
}

bootstrap().catch((err) => {
  console.error("Credit service failed", err);
  process.exit(1);
});