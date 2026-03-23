'use strict';

const fs = require('fs');
const path = require('path');
const { createClient, connectWithRetry } = require('../shared/kafka');
const { upsertOrder, dataDir, ensureDataDir } = require('../shared/state');
const { TOPICS, EVENTS } = require('../shared/constants');

const notificationsFile = path.join(dataDir, 'notifications.log');

const kafka = createClient('notification-service');
const consumer = kafka.consumer({ groupId: 'notification-group' });

async function start() {
  await connectWithRetry('notification-service', async () => {
    await consumer.connect();
    await consumer.subscribe({ topic: TOPICS.PAYMENTS, fromBeginning: false });
  });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());
      const line = `[notification-service] ${new Date().toISOString()} - Confirmation envoyée pour ${event.orderId} (${event.amount} ${event.currency})\n`;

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
  console.error('[notification-service] Erreur fatale:', error);
  process.exit(1);
});
