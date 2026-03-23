'use strict';

const fs = require('fs');
const path = require('path');
const { createClient, connectWithRetry } = require('../shared/kafka');
const { dataDir, ensureDataDir } = require('../shared/state');

const auditFile = path.join(dataDir, 'audit.log');
const topics = ['orders-topic', 'inventory-topic', 'payments-topic'];

const kafka = createClient('audit-service');
const consumer = kafka.consumer({ groupId: 'audit-group' });

async function start() {
  await connectWithRetry('audit-service', async () => {
    await consumer.connect();
    for (const topic of topics) {
      await consumer.subscribe({ topic, fromBeginning: false });
    }
  });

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
