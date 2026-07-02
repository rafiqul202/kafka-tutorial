import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "analytic-service",
  brokers: ["localhost:9094","localhost:9095","localhost:9096"],
});

const consumer = kafka.consumer({groupId:"analytic-service"});

const connectToKafka = async () => {
  try {
    await consumer.connect();
    await consumer.subscribe({
      topics: ['payment-successful',"order-successful","email-successful"],
      fromBeginning:true
    })
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        switch (topic) {
          case 'payment-successful': {
            const value = message.value.toString();
            const { userId, cart } = JSON.parse(value);

            const total = cart
              ?.reduce((priv, curr) => priv + curr.price, 0)
              .toFixed(2);
            console.log(`Analytic consumer : User ${userId} paid ${total}`);
          }
            break;
          case "order-successful":
            {
              const value = message.value.toString();
              const { userId, orderId } = JSON.parse(value);
              console.log(`Analytic consumer: Order id ${orderId} crated for user id ${userId}`)
            }
            break;
          case "email-successful": {
            const value = message.value.toString();
            const { userId, emailId } = JSON.parse(value)
            console.log(`Analytic consumer: Email id ${emailId} send to user id ${userId}`)
          }
        }
       
      }
    })
  } catch (error) {
    console.log("Error connection to kafka payment index", error);
  }
};
connectToKafka()