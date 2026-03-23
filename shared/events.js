'use strict';

function createEvent(eventType, source, payload) {
  return {
    eventId: crypto.randomUUID(),
    eventType,
    source,
    timestamp: new Date().toISOString(),
    ...payload,
  };
}

module.exports = { createEvent };
