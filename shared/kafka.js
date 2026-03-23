'use strict';

const { Kafka, logLevel } = require('kafkajs');

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');

function wait(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function createClient(clientId) {
  return new Kafka({ clientId, brokers, logLevel: logLevel.NOTHING });
}

async function connectWithRetry(clientId, connectFn) {
  for (let attempt = 1; attempt <= 20; attempt += 1) {
    try {
      await connectFn();
      console.log(`[${clientId}] Connecté à Kafka`);
      return;
    } catch (error) {
      console.log(`[${clientId}] Tentative ${attempt}/20 - Kafka pas encore prêt: ${error.message}`);
      await wait(3000);
    }
  }
  throw new Error('Impossible de se connecter à Kafka');
}

module.exports = { createClient, connectWithRetry };
