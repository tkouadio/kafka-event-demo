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

const SERVICES = {
  ORDER_API: 'order-api',
  INVENTORY: 'inventory-service',
  PAYMENT: 'payment-service',
  NOTIFICATION: 'notification-service',
  AUDIT: 'audit-service',
};

const GROUPS = {
  INVENTORY: 'inventory-group',
  PAYMENT: 'payment-group',
  NOTIFICATION: 'notification-group',
  AUDIT: 'audit-group',
};

module.exports = { TOPICS, EVENTS, SERVICES, GROUPS };
