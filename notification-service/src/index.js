const fs = require('fs');
const path = require('path');
const { Kafka, logLevel } = require('kafkajs');

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const dataDir = '/app/data';
const stateFile = path.join(dataDir, 'state.json');
const notificationsFile = path.join(dataDir, 'notifications.log');

const kafka = new Kafka({
  clientId: 'notification-service',
  brokers,
  logLevel: logLevel.NOTHING,
});

const consumer = kafka.consumer({ groupId: 'notification-group' });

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
      await consumer.subscribe({ topic: 'payments-topic', fromBeginning: false });
      console.log('[notification-service] Connecté à Kafka');
      return;
    } catch (error) {
      console.log(`[notification-service] Tentative ${attempt}/20 - Kafka pas encore prêt: ${error.message}`);
      try { await consumer.disconnect(); } catch (_) {}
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
      const line = `[notification-service] ${new Date().toISOString()} - Confirmation envoyée pour ${event.orderId} (${event.amount} ${event.currency})\n`;

      ensureDataDir();
      fs.appendFileSync(notificationsFile, line);
      upsertOrder(event.orderId, {
        notificationStatus: 'SENT',
        status: 'COMPLETED',
        lastEvent: 'notification.sent',
      });

      console.log(line.trim());
    },
  });
}

start().catch((error) => {
  console.error('[notification-service] Erreur fatale:', error);
  process.exit(1);
});
