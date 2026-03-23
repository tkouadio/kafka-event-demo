'use strict';

const TOPICS = {
  ORDERS: 'orders-topic',
  INVENTORY: 'inventory-topic',
  PAYMENTS: 'payments-topic',
};

const EVENTS = {
  ORDER_CREATED: 'order.created',
  INVENTORY_RESERVED: 'inventory.reserved',
  PAYMENT_COMPLETED: 'payment.completed',
  NOTIFICATION_SENT: 'notification.sent',
};

module.exports = { TOPICS, EVENTS };
