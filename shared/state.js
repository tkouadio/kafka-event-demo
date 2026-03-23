'use strict';

const fs = require('fs');
const path = require('path');

const dataDir = '/app/data';
const stateFile = path.join(dataDir, 'state.json');

function ensureDataDir() {
  fs.mkdirSync(dataDir, { recursive: true });
}

function readState() {
  ensureDataDir();
  if (!fs.existsSync(stateFile)) return { orders: {} };
  return JSON.parse(fs.readFileSync(stateFile, 'utf8'));
}

function writeState(state) {
  ensureDataDir();
  fs.writeFileSync(stateFile, JSON.stringify(state, null, 2));
}

function upsertOrder(orderId, patch) {
  const state = readState();
  state.orders[orderId] = {
    ...(state.orders[orderId] || {}),
    ...patch,
    updatedAt: new Date().toISOString(),
  };
  writeState(state);
}

module.exports = { dataDir, readState, writeState, upsertOrder, ensureDataDir };
