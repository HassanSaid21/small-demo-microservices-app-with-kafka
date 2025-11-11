import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9094" ,"localhost:9095" ,"localhost:9096"],
});

const consumer = kafka.consumer({ groupId: "analytic-service" });

const run = async () => {
  try {
    await consumer.connect();
     console.log('..............................analytic servivse is connected ');
    await consumer.subscribe({
      topics: ["payment-successful", "email-successful" ,  "order-successful"],
      fromBeginning: true, //*  this mean when conection is lost and come back again it will refetch messages from beginnig not from where it stopped
    });

    consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        switch (topic) {
          case "payment-successful":
            {
              const { cart, userId } = JSON.parse(value);
              const total = cart
                .reduce((acc, item) => acc + item.price, 0)
                .toFixed(2);
              console.log(
                `Analytic Consumer  User:  ${userId}   paid  ${total}`
              );
            }
            break;

          case "email-successful":
            {
              const { emailId, userId } = JSON.parse(value);

              console.log(
                `Analytic Consumer  User:  ${userId}   recived  email ${emailId}`
              );
            }
            break;

          case "order-successful":
            {
              const { orderId, userId } = JSON.parse(value);

              console.log(
                `Analytic Consumer  User:  ${userId}   pordered the order ${orderId}`
              );
            }

            break;

          default:
            break;
        }
      },
    });
  } catch (err) {
    console.log("Error:", err);
  }
};

run();
