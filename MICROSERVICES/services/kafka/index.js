import { Kafka } from "kafkajs";
// create a client instance
const kafka = new Kafka({
  clientId: "kafka-service",
  brokers: ["localhost:9094" ,"localhost:9095" ,"localhost:9096"],
});
// create admin  in kafka
const admin = kafka.admin();

// create connection and topics
const run = async () => {
  await admin.connect();
  await admin.createTopics({
    topics: [{ topic: "payment-successful" }, { topic: "order-successful" }],
  });
};
