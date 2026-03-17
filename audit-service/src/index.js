const fs = require('fs');
const path = require('path');
const { Kafka, logLevel } = require('kafkajs');

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const dataDir = '/app/data';
const auditFile = path.join(dataDir, 'audit.log');

const kafka = new Kafka({
  clientId: 'audit-service',
  brokers,
  logLevel: logLevel.NOTHING,
});

const consumer = kafka.consumer({ groupId: 'audit-group' });
const topics = ['orders-topic', 'inventory-topic', 'payments-topic'];

function ensureDataDir() {
  fs.mkdirSync(dataDir, { recursive: true });
}

async function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function connectKafka() {
  for (let attempt = 1; attempt <= 20; attempt += 1) {
    try {
      await consumer.connect();
      for (const topic of topics) {
        await consumer.subscribe({ topic, fromBeginning: false });
      }
      console.log('[audit-service] Connecté à Kafka');
      return;
    } catch (error) {
      console.log(`[audit-service] Tentative ${attempt}/20 - Kafka pas encore prêt: ${error.message}`);
      try { await consumer.disconnect(); } catch (_) {}
      await wait(3000);
    }
  }
  throw new Error('Impossible de se connecter à Kafka');
}

async function start() {
  await connectKafka();

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const event = JSON.parse(message.value.toString());
      const line = `[audit-service] ${new Date().toISOString()} | topic=${topic} | type=${event.eventType} | orderId=${event.orderId}\n`;
      ensureDataDir();
      fs.appendFileSync(auditFile, line);
      console.log(line.trim());
    },
  });
}

start().catch((error) => {
  console.error('[audit-service] Erreur fatale:', error);
  process.exit(1);
});
