'use strict';

const fs = require('fs');
const path = require('path');
const { createClient, connectWithRetry } = require('../shared/kafka');
const { dataDir, ensureDataDir } = require('../shared/state');
const { TOPICS, SERVICES, GROUPS } = require('../shared/constants');

const auditFile = path.join(dataDir, 'audit.log');
const topics = [TOPICS.ORDERS, TOPICS.INVENTORY, TOPICS.PAYMENTS];

const kafka = createClient(SERVICES.AUDIT);
const consumer = kafka.consumer({ groupId: GROUPS.AUDIT });

async function start() {
  await connectWithRetry(SERVICES.AUDIT, async () => {
    await consumer.connect();
    for (const topic of topics) {
      await consumer.subscribe({ topic, fromBeginning: false });
    }
  });

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const event = JSON.parse(message.value.toString());
      const line = `[${SERVICES.AUDIT}] ${new Date().toISOString()} | topic=${topic} | type=${event.eventType} | orderId=${event.orderId}\n`;
      ensureDataDir();
      fs.appendFileSync(auditFile, line);
      console.log(line.trim());
    },
  });
}

start().catch((error) => {
  console.error(`[${SERVICES.AUDIT}] Erreur fatale:`, error);
  process.exit(1);
});
