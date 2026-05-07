import { Kafka } from "kafkajs";

async function bootstrap() {
  const kafka = new Kafka({
    brokers: [process.env.KAFKA_BROKER || "kafka:9092"],
  });

  const consumer = kafka.consumer({ groupId: "risk-group" });
  const producer = kafka.producer();

  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({
    topic: "credit.checked",
    fromBeginning: false,
  });

  console.log("Risk service subscribed to credit.checked");

  await consumer.run({
    eachMessage: async ({ message }: any) => {
      const payload = JSON.parse(message.value!.toString());
      const replyTo = message.headers?.["reply-to"]?.toString();

      console.log("Risk received credit.checked:", payload.applicationId);

      let risk = "LOW";
      if (payload.score < 600) risk = "HIGH";
      else if (payload.score < 700) risk = "MEDIUM";

      const result = {
        applicationId: payload.applicationId,
        userId: payload.userId,
        risk,
        details: { score: payload.score },
        checkedAt: new Date().toISOString(),
      };

      // Send result back to saga via reply-to topic
      if (replyTo) {
        await producer.send({
          topic: replyTo,
          messages: [{ key: payload.applicationId, value: JSON.stringify(result) }],
        });
      }

      // Also emit to risk.checked for downstream services, forwarding reply-to header
      await producer.send({
        topic: "risk.checked",
        messages: [{
          key: payload.applicationId,
          value: JSON.stringify(result),
          headers: replyTo ? { "reply-to": replyTo } : {},
        }],
      });

      console.log("Risk emitted risk.checked for", payload.applicationId, "risk=", risk);
    },
  });
}

bootstrap().catch((err) => {
  console.error("Risk service failed", err);
  process.exit(1);
});