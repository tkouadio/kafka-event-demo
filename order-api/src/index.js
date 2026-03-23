'use strict';

const express = require('express');
const { createClient, connectWithRetry } = require('../shared/kafka');
const { readState, upsertOrder } = require('../shared/state');
const { createEvent } = require('../shared/events');
const { TOPICS, EVENTS, SERVICES } = require('../shared/constants');

const PORT = Number(process.env.PORT || 3000);
const ALL_TOPICS = [TOPICS.ORDERS, TOPICS.INVENTORY, TOPICS.PAYMENTS];

const kafka = createClient(SERVICES.ORDER_API);
const producer = kafka.producer();
const admin = kafka.admin();

async function start() {
  await connectWithRetry(SERVICES.ORDER_API, async () => {
    await admin.connect();
    await admin.createTopics({
      waitForLeaders: true,
      topics: ALL_TOPICS.map((topic) => ({ topic, numPartitions: 1, replicationFactor: 1 })),
    });
    await admin.disconnect();
    await producer.connect();
  });

  const app = express();
  app.use(express.json());

  app.get('/health', (_req, res) => res.json({ ok: true, service: 'order-api' }));
  app.get('/state', (_req, res) => res.json(readState()));

  app.post('/orders', async (req, res) => {
    try {
      const { orderId, customer, product, quantity, amount } = req.body || {};
      if (!orderId || !customer || !product || !quantity) {
        return res.status(400).json({ ok: false, message: 'Champs requis: orderId, customer, product, quantity' });
      }

      const event = createEvent(EVENTS.ORDER_CREATED, SERVICES.ORDER_API, {
        orderId, customer, product, quantity,
        amount: Number(amount || quantity * 100),
        currency: 'CAD',
      });

      upsertOrder(orderId, {
        orderId, customer, product, quantity,
        amount: event.amount, currency: 'CAD',
        status: 'CREATED', lastEvent: event.eventType,
      });

      await producer.send({ topic: TOPICS.ORDERS, messages: [{ key: orderId, value: JSON.stringify(event) }] });
      console.log(`[${SERVICES.ORDER_API}] order.created publié pour ${orderId}`);
      return res.status(202).json({ ok: true, message: 'Commande publiée', event });
    } catch (error) {
      console.error(`[${SERVICES.ORDER_API}] Erreur POST /orders:`, error);
      return res.status(500).json({ ok: false, message: error.message });
    }
  });

  app.listen(PORT, () => console.log(`[${SERVICES.ORDER_API}] API démarrée sur http://localhost:${PORT}`));
}

start().catch((error) => {
  console.error(`[${SERVICES.ORDER_API}] Erreur fatale:`, error);
  process.exit(1);
});
