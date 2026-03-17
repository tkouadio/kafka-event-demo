const express = require('express');
const fs = require('fs');
const path = require('path');
const { Kafka, logLevel } = require('kafkajs');

const PORT = Number(process.env.PORT || 3000);
const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const dataDir = '/app/data';
const stateFile = path.join(dataDir, 'state.json');

const kafka = new Kafka({
  clientId: 'order-api',
  brokers,
  logLevel: logLevel.NOTHING,
});

const producer = kafka.producer();
const admin = kafka.admin();

const TOPICS = ['orders-topic', 'inventory-topic', 'payments-topic'];

function ensureDataDir() {
  fs.mkdirSync(dataDir, { recursive: true });
}

function readState() {
  ensureDataDir();
  if (!fs.existsSync(stateFile)) {
    return { orders: {} };
  }
  return JSON.parse(fs.readFileSync(stateFile, 'utf8'));
}

function writeState(state) {
  ensureDataDir();
  fs.writeFileSync(stateFile, JSON.stringify(state, null, 2));
}

function upsertOrder(orderId, patch) {
  const state = readState();
  state.orders[orderId] = {
    ...(state.orders[orderId] || {}),
    ...patch,
    updatedAt: new Date().toISOString(),
  };
  writeState(state);
}

async function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function connectKafka() {
  for (let attempt = 1; attempt <= 20; attempt += 1) {
    try {
      await admin.connect();
      await admin.createTopics({
        waitForLeaders: true,
        topics: TOPICS.map((topic) => ({ topic, numPartitions: 1, replicationFactor: 1 })),
      });
      await admin.disconnect();

      await producer.connect();
      console.log('[order-api] Connecté à Kafka');
      return;
    } catch (error) {
      console.log(`[order-api] Tentative ${attempt}/20 - Kafka pas encore prêt: ${error.message}`);
      try { await admin.disconnect(); } catch (_) {}
      try { await producer.disconnect(); } catch (_) {}
      await wait(3000);
    }
  }
  throw new Error('Impossible de se connecter à Kafka');
}

async function start() {
  await connectKafka();

  const app = express();
  app.use(express.json());

  app.get('/health', (_req, res) => {
    res.json({ ok: true, service: 'order-api' });
  });

  app.get('/state', (_req, res) => {
    res.json(readState());
  });

  app.post('/orders', async (req, res) => {
    try {
      const { orderId, customer, product, quantity, amount } = req.body || {};

      if (!orderId || !customer || !product || !quantity) {
        return res.status(400).json({
          ok: false,
          message: 'Champs requis: orderId, customer, product, quantity',
        });
      }

      const event = {
        eventId: crypto.randomUUID(),
        eventType: 'order.created',
        source: 'order-api',
        orderId,
        customer,
        product,
        quantity,
        amount: Number(amount || quantity * 100),
        currency: 'CAD',
        timestamp: new Date().toISOString(),
      };

      upsertOrder(orderId, {
        orderId,
        customer,
        product,
        quantity,
        amount: event.amount,
        currency: 'CAD',
        status: 'CREATED',
        lastEvent: event.eventType,
      });

      await producer.send({
        topic: 'orders-topic',
        messages: [{ key: orderId, value: JSON.stringify(event) }],
      });

      console.log(`[order-api] order.created publié pour ${orderId}`);
      return res.status(202).json({ ok: true, message: 'Commande publiée', event });
    } catch (error) {
      console.error('[order-api] Erreur POST /orders:', error);
      return res.status(500).json({ ok: false, message: error.message });
    }
  });

  app.listen(PORT, () => {
    console.log(`[order-api] API démarrée sur http://localhost:${PORT}`);
  });
}

start().catch((error) => {
  console.error('[order-api] Erreur fatale:', error);
  process.exit(1);
});
