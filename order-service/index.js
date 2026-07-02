import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "order-service",
  brokers: ["localhost:9094", "localhost:9095", "localhost:9096"],
});
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: "order-service" });

const connectToKafka = async () => {
  try {
    await producer.connect();
    await consumer.connect();
    await consumer.subscribe({
      topic: "payment-successful",
      fromBeginning: true,
    });
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value.toString();
        const { userId, cart } = JSON.parse(value);
        //TODO: Create order on DB .
        const dummyOrderid = "123456789";
        console.log(`Order consume or created for the user id: ${userId}`)
        await producer.send({
          topic: 'order-successful',
          messages:[{value:JSON.stringify({userId,orderId:dummyOrderid})}]
        })
      }
    });
  } catch (error) {
    console.log("Error connection to kafka payment index", error);
  }
};
connectToKafka();
