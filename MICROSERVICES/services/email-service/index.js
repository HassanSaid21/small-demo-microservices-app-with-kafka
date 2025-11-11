import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "email-service",
  brokers: ["localhost:9094" ,"localhost:9095" ,"localhost:9096"],
});

const producer = kafka.producer();

const consumer = kafka.consumer({ groupId: "eamil-service" });

const run = async () => {
  try {
    await producer.connect();

    await consumer.connect();
    await consumer.subscribe({
      topic: "order-successful",
      fromBeginning: true, //*  this mean when conection is lost and come back again it will fetch old messages again
    });
    consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        const { userId } = JSON.parse(value);
        // TODO :send email to the user
        const dummyId = "12345823002";
        await producer.send({
          topic: "email-successful",
          messages: [
            {
              value: JSON.stringify({
                userId: userId ? userId : "1234",
                emailId: dummyId,
              }),
            },
          ],
        });

        console.log(`email consumer : email sent to user id ${userId}`);
      },
    });
  } catch (err) {
    console.log("Error:", err);
  }
};

run();
