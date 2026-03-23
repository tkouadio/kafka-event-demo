'use strict';

const { createClient, connectWithRetry } = require('../shared/kafka');
const { upsertOrder } = require('../shared/state');
const { createEvent } = require('../shared/events');
const { TOPICS, EVENTS, SERVICES, GROUPS } = require('../shared/constants');

const kafka = createClient(SERVICES.PAYMENT);
const consumer = kafka.consumer({ groupId: GROUPS.PAYMENT });
const producer = kafka.producer();

async function start() {
  await connectWithRetry(SERVICES.PAYMENT, async () => {
    await consumer.connect();
    await producer.connect();
    await consumer.subscribe({ topic: TOPICS.INVENTORY, fromBeginning: false });
  });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const event = JSON.parse(message.value.toString());
      console.log(`[${SERVICES.PAYMENT}] inventory.reserved reçu pour ${event.orderId}`);

      const newEvent = createEvent(EVENTS.PAYMENT_COMPLETED, SERVICES.PAYMENT, {
        orderId: event.orderId,
        customer: event.customer,
        product: event.product,
        quantity: event.quantity,
        amount: event.amount,
        currency: event.currency,
        paymentStatus: 'PAID',
      });

      upsertOrder(event.orderId, {
        paymentStatus: 'PAID',
        status: 'PAID',
        lastEvent: newEvent.eventType,
      });

      await producer.send({ topic: TOPICS.PAYMENTS, messages: [{ key: event.orderId, value: JSON.stringify(newEvent) }] });
      console.log(`[${SERVICES.PAYMENT}] payment.completed publié pour ${event.orderId}`);
    },
  });
}

start().catch((error) => {
  console.error(`[${SERVICES.PAYMENT}] Erreur fatale:`, error);
  process.exit(1);
});
