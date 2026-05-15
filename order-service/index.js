const express = require('express');
const { v4: uuidv4 } = require('uuid');
const kafka = require('./kafka');

const app = express();
app.use(express.json());

const producer = kafka.producer();
const TOPIC = 'order-events';

async function startProducer() {
  await producer.connect();
  console.log('[Order Service] Kafka producer connected.');
}

// POST /orders - Create a new order
app.post('/orders', async (req, res) => {
  const { item, quantity, customerId } = req.body;

  if (!item || !quantity || !customerId) {
    return res.status(400).json({ error: 'item, quantity, and customerId are required.' });
  }

  const order = {
    orderId: uuidv4(),
    item,
    quantity,
    customerId,
    status: 'CREATED',
    timestamp: new Date().toISOString(),
  };

  try {
    await producer.send({
      topic: TOPIC,
      messages: [{ key: order.orderId, value: JSON.stringify(order) }],
    });

    console.log(`[Order Service] Order published:`, order);
    res.status(201).json({ message: 'Order created successfully.', order });
  } catch (err) {
    console.error('[Order Service] Failed to publish order:', err);
    res.status(500).json({ error: 'Failed to create order.' });
  }
});

// GET /health
app.get('/health', (req, res) => res.json({ 
  status: 'ok', 
  service: 'order-service' 
}));

const PORT = process.env.PORT || 3000;

async function start() {
  await startProducer();
  app.listen(PORT, () => {
    console.log(`[Order Service] REST API listening on port ${PORT}`);
  });
}

start().catch((err) => {
  console.error('[Order Service] Fatal error:', err);
  process.exit(1);
});
