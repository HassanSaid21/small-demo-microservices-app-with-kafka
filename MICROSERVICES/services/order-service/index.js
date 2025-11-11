    
   import {Kafka}  from "kafkajs"



   const kafka=  new Kafka({
     clientId : 'order-service' , 
     brokers : ["localhost:9094" ,"localhost:9095" ,"localhost:9096"],

   })

   const producer = kafka.producer()

   const consumer  =  kafka.consumer({groupId : 'order-service'})

   const  run = async ()=>{
     try {
      await producer.connect()

      await  consumer.connect()
       await consumer.subscribe({
         topic :'payment-successful' ,
         fromBeginning :  true   //*  this mean when conection is lost and come back again it will fetch old messages again
       })
         consumer.run({
           eachMessage :  async ({topic , partition ,message})=>{
             const value = message.value.toString()
            const  {cart , userId} = JSON.parse(value)
            console.log(`order consumer : order created for user id  ${userId}`);
            // TODO create order on DB
            const dummyId = '12345'
      await producer.send({
        topic : 'order-successful' ,
        messages : [ {value:JSON.stringify({userId  , orderId : dummyId})}]
      })

           }
         })
     }
     catch(err){
       console.log('Error:' ,err);
     }
   }


    
   run()