import { Kafka } from "kafkajs";

async function bootstrap() {
  const kafka = new Kafka({
    brokers: [process.env.KAFKA_BROKER || "kafka:9092"],
  });

  const consumer = kafka.consumer({ groupId: "kyc-group" });
  const producer = kafka.producer();

  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({
    topic: "loan.requested",
    fromBeginning: false,
  });

  console.log("KYC service subscribed to loan.requested");

  await consumer.run({
    eachMessage: async ({ message }: any) => {
      const payload = JSON.parse(message.value!.toString());
      const replyTo = message.headers?.["reply-to"]?.toString();

      console.log("KYC received loan.requested:", payload.applicationId);

      const kycStatus = payload.userId ? "PASSED" : "FAILED";

      const result = {
        applicationId: payload.applicationId,
        userId: payload.userId,
        kycStatus,
        checkedAt: new Date().toISOString(),
      };

      // Send result back to saga via reply-to topic
      if (replyTo) {
        await producer.send({
          topic: replyTo,
          messages: [{ key: payload.applicationId, value: JSON.stringify(result) }],
        });
      }

      // Also emit to kyc.completed for downstream services, forwarding reply-to header
      await producer.send({
        topic: "kyc.completed",
        messages: [{
          key: payload.applicationId,
          value: JSON.stringify(result),
          headers: replyTo ? { "reply-to": replyTo } : {},
        }],
      });

      console.log("KYC emitted kyc.completed for", payload.applicationId, "kycStatus=", kycStatus);
    },
  });
}

bootstrap().catch((err) => {
  console.error("KYC service failed", err);
  process.exit(1);
});