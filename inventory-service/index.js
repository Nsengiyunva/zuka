const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'inventory-service',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'inventory-group' });
const TOPIC = 'order-events';

// Simulated in-memory inventory
const inventory = {
  Laptop: 50,
  Phone: 100,
  Headphones: 75,
  Monitor: 30,
  Keyboard: 120,
  Mouse: 200,
};

async function start() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: false });

  console.log('[Inventory Service] Consumer connected and subscribed to', TOPIC);

  await consumer.run({
    eachMessage: async ({ message }) => {
      const order = JSON.parse(message.value.toString());

      console.log(`[Inventory Service] Processing order ${order.orderId}...`);

      if (inventory[order.item] !== undefined) {
        if (inventory[order.item] >= order.quantity) {
          inventory[order.item] -= order.quantity;
          console.log(
            `[Inventory Service] ✅ Stock updated — ${order.item}: ${inventory[order.item]} remaining`
          );
        } else {
          console.warn(
            `[Inventory Service] ⚠️  Insufficient stock for ${order.item}. ` +
            `Requested: ${order.quantity}, Available: ${inventory[order.item]}`
          );
        }
      } else {
        console.warn(`[Inventory Service] ⚠️  Unknown item: ${order.item}`);
      }
    },
  });
}

start().catch((err) => {
  console.error('[Inventory Service] Fatal error:', err);
  process.exit(1);
});
