import express from "express";
import cors from "cors";
import { Kafka } from "kafkajs";


const app = express();
app.use(cors({
  origin: "http://localhost:3000"
}));
app.use(express.json());

const kafka = new Kafka({
  clientId: "payment-service",
  brokers: ["localhost:9094", "localhost:9095", "localhost:9096"],
});

const producer = kafka.producer();

const connectToKafka = async () => {
  try {
    await producer.connect();
    console.log("producer connected")
  } catch (error) {
    console.log("Error connection to kafka payment index",error)
  }
}

app.post("/payment-service", async (req, res) => {
  const { cart } = req.body;
  // ASSUME THAT WE GET THE COOKIE AND DECRYPT THE USER ID
  const userId = "123";
  // TODO: PAYMENT

 
  // TODO: KAFKA

  await producer.send({
    topic: "payment-successful",
    messages:[{value:JSON.stringify({userId,cart})}]
  })
  return res.status(200).json("Payment successful");
});

app.use((error, req, res, next) => {
  res.status(error.status ||500).json({
    message: error.message
  })
})



app.listen(8000, () => {
  connectToKafka();
  console.log("Payment service is running on port 8000")
})