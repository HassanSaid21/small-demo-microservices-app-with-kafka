import express from "express";
import cors from "cors";
import { Kafka } from "kafkajs";

const app = express();

app.use(
  cors({
    origin: "http://localhost:3000",
  })
);

app.use(express.json());

const kafka = new Kafka({
  clientId: "payment-service",
  brokers: ["localhost:9094" ,"localhost:9095" ,"localhost:9096"],
});
const producer = kafka.producer();
const connectToKafka = async () =>{
  try{
    await producer.connect()
   console.log('producer connected');
  }
  catch(err){
    throw new Error(err.message)
  }
}

  app.post("/payment-service", async (req, res) => {
    const { cart } = req.body;
    // Assume that we got user coookies and decrypt the userId
    const userId = "123";
    // kafka  
    await producer.send({
      topic : 'payment-successful' , 
      messages :[{ value :JSON.stringify({cart ,  userId}) , }]
    })
    console.log("api hit");
    return res.status(200).send("payment successfully");
  });


  // error handling
app.use((err, req, res, next) => {
  return res.status(err.status || 500).send(err.message);
});

app.listen(8000, (err) => {
   connectToKafka()
  if (err) console.log(err);
  console.log("payment service is running on port 8000");
});
