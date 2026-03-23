'use strict';

const { createClient, connectWithRetry } = require('../shared/kafka');
const { upsertOrder } = require('../shared/state');
const { createEvent } = require('../shared/events');
const { TOPICS, EVENTS, SERVICES, GROUPS } = require('../shared/constants');

const kafka = createClient(SERVICES.INVENTORY);
const consumer = kafka.consumer({ groupId: GROUPS.INVENTORY });
const producer = kafka.producer();

async function start() {
  await connectWithRetry(SERVICES.INVENTORY, async () => {
    await consumer.connect();
    await producer.connect();
    await consumer.subscribe({ topic: TOPICS.ORDERS, fromBeginning: false });
  });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());
      console.log(`[${SERVICES.INVENTORY}] order.created reçu pour ${event.orderId}`);

      const newEvent = createEvent(EVENTS.INVENTORY_RESERVED, SERVICES.INVENTORY, {
        orderId: event.orderId,
        customer: event.customer,
        product: event.product,
        quantity: event.quantity,
        amount: event.amount,
        currency: event.currency,
        inventoryStatus: 'RESERVED',
      });

      upsertOrder(event.orderId, {
        orderId: event.orderId,
        customer: event.customer,
        product: event.product,
        quantity: event.quantity,
        amount: event.amount,
        currency: event.currency,
        inventoryStatus: 'RESERVED',
        status: 'INVENTORY_RESERVED',
        lastEvent: newEvent.eventType,
      });

      await producer.send({ topic: TOPICS.INVENTORY, messages: [{ key: event.orderId, value: JSON.stringify(newEvent) }] });
      console.log(`[${SERVICES.INVENTORY}] inventory.reserved publié pour ${event.orderId}`);
    },
  });
}

start().catch((error) => {
  console.error(`[${SERVICES.INVENTORY}] Erreur fatale:`, error);
  process.exit(1);
});
