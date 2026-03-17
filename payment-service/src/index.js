const fs = require('fs');
const path = require('path');
const { Kafka, logLevel } = require('kafkajs');

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const dataDir = '/app/data';
const stateFile = path.join(dataDir, 'state.json');

const kafka = new Kafka({
  clientId: 'payment-service',
  brokers,
  logLevel: logLevel.NOTHING,
});

const consumer = kafka.consumer({ groupId: 'payment-group' });
const producer = kafka.producer();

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
      await consumer.connect();
      await producer.connect();
      await consumer.subscribe({ topic: 'inventory-topic', fromBeginning: false });
      console.log('[payment-service] Connecté à Kafka');
      return;
    } catch (error) {
      console.log(`[payment-service] Tentative ${attempt}/20 - Kafka pas encore prêt: ${error.message}`);
      try { await consumer.disconnect(); } catch (_) {}
      try { await producer.disconnect(); } catch (_) {}
      await wait(3000);
    }
  }
  throw new Error('Impossible de se connecter à Kafka');
}

async function start() {
  await connectKafka();

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());
      console.log(`[payment-service] inventory.reserved reçu pour ${event.orderId}`);

      const newEvent = {
        eventId: crypto.randomUUID(),
        eventType: 'payment.completed',
        source: 'payment-service',
        orderId: event.orderId,
        customer: event.customer,
        product: event.product,
        quantity: event.quantity,
        amount: event.amount,
        currency: event.currency,
        paymentStatus: 'PAID',
        timestamp: new Date().toISOString(),
      };

      upsertOrder(event.orderId, {
        paymentStatus: 'PAID',
        status: 'PAID',
        lastEvent: newEvent.eventType,
      });

      await producer.send({
        topic: 'payments-topic',
        messages: [{ key: event.orderId, value: JSON.stringify(newEvent) }],
      });

      console.log(`[payment-service] payment.completed publié pour ${event.orderId}`);
    },
  });
}

start().catch((error) => {
  console.error('[payment-service] Erreur fatale:', error);
  process.exit(1);
});
