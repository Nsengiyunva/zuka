const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'notification-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'notification-group' });
const TOPIC = 'order-events';

async function start() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: false });

  console.log('[Notification Service] Consumer connected and subscribed to', TOPIC);

  await consumer.run({
    eachMessage: async ({ message }) => {
      const order = JSON.parse(message.value.toString());

      console.log(`[Notification Service] 📬 New order received!`);
      console.log(`  Order ID   : ${order.orderId}`);
      console.log(`  Customer   : ${order.customerId}`);
      console.log(`  Item       : ${order.item}`);
      console.log(`  Quantity   : ${order.quantity}`);
      console.log(`  Status     : ${order.status}`);
      console.log(`  Timestamp  : ${order.timestamp}`);

      await sendNotification(order);
    },
  });
}

async function sendNotification(order) {
  // Replace with real email/SMS logic e.g. Nodemailer or Twilio
  console.log(
    `[Notification Service] ✉️  Notification sent to customer ${order.customerId}: ` +
    `"Your order for ${order.quantity}x ${order.item} has been received (ID: ${order.orderId})."`
  );
}

start().catch((err) => {
  console.error('[Notification Service] Fatal error:', err);
  process.exit(1);
});
