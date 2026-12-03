'use strict'

const fp = require('fastify-plugin')
const { randomUUID } = require('crypto')

// Sends one event per order item to Azure Event Hubs for business analytics.
// When EVENTHUB_CONNECTION_STRING or EVENTHUB_NAME is not set, the events are
// skipped, so the service still runs locally with only a message queue.
module.exports = fp(async function (fastify) {
  const connectionString = process.env.EVENTHUB_CONNECTION_STRING
  const eventHubName = process.env.EVENTHUB_NAME
  let producer = null

  if (connectionString && eventHubName) {
    const { EventHubProducerClient } = require('@azure/event-hubs')
    producer = new EventHubProducerClient(connectionString, eventHubName)
    fastify.addHook('onClose', async () => {
      await producer.close()
    })
  } else {
    fastify.log.info('Event Hubs is not configured. Order events are skipped.')
  }

  // Builds the events for one order: one event for each item in the order.
  fastify.decorate('buildOrderEvents', function (order) {
    const items = order && Array.isArray(order.items) ? order.items : []
    const orderRef = randomUUID()
    const eventTime = new Date().toISOString()
    return items.map(item => ({
      orderRef,
      productId: Number(item.productId),
      quantity: Number(item.quantity),
      price: Number(item.price),
      eventTime
    }))
  })

  // Returns the number of events sent (0 when Event Hubs is not configured).
  fastify.decorate('sendOrderEvents', async function (order) {
    if (!producer) return 0
    const events = fastify.buildOrderEvents(order)
    if (events.length === 0) return 0
    const batch = await producer.createBatch()
    for (const event of events) {
      if (!batch.tryAdd({ body: event })) {
        throw new Error('Order event does not fit in one batch')
      }
    }
    await producer.sendBatch(batch)
    return events.length
  })
})
