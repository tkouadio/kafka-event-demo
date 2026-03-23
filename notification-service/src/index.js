'use strict';

const fs = require('fs');
const path = require('path');
const { createClient, connectWithRetry } = require('../shared/kafka');
const { upsertOrder, dataDir, ensureDataDir } = require('../shared/state');
const { TOPICS, EVENTS, SERVICES, GROUPS } = require('../shared/constants');

const notificationsFile = path.join(dataDir, 'notifications.log');

const kafka = createClient(SERVICES.NOTIFICATION);
const consumer = kafka.consumer({ groupId: GROUPS.NOTIFICATION });

async function start() {
  await connectWithRetry(SERVICES.NOTIFICATION, async () => {
    await consumer.connect();
    await consumer.subscribe({ topic: TOPICS.PAYMENTS, fromBeginning: false });
  });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());
      const line = `[${SERVICES.NOTIFICATION}] ${new Date().toISOString()} - Confirmation envoyée pour ${event.orderId} (${event.amount} ${event.currency})\n`;

      ensureDataDir();
      fs.appendFileSync(notificationsFile, line);
      upsertOrder(event.orderId, {
        notificationStatus: 'SENT',
        status: 'COMPLETED',
        lastEvent: EVENTS.NOTIFICATION_SENT,
      });

      console.log(line.trim());
    },
  });
}

start().catch((error) => {
  console.error(`[${SERVICES.NOTIFICATION}] Erreur fatale:`, error);
  process.exit(1);
});
