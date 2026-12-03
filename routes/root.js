'use strict'

module.exports = async function (fastify, opts) {
  fastify.post('/', async function (request, reply) {
    const msg = request.body
    try {
      await fastify.sendMessage(Buffer.from(JSON.stringify(msg)))
    } catch (err) {
      request.log.error({ err }, 'Order queue delivery failed')
      return reply.code(503).send({ error: 'Order queue did not confirm delivery' })
    }
    // The order is already in the queue. A problem with the analytics events
    // is logged and does not fail the order.
    try {
      const sent = await fastify.sendOrderEvents(msg)
      if (sent > 0) request.log.info({ sent }, 'Order events sent to Event Hubs')
    } catch (err) {
      request.log.error({ err }, 'Order events were not sent to Event Hubs')
    }
    return reply.code(201).send()
  })

  fastify.get('/health', async function (request, reply) {
    const appVersion = process.env.APP_VERSION || '0.1.0'
    return { status: 'ok', version: appVersion }
  })

  fastify.get('/hugs', async function (request, reply) {
    return { hugs: fastify.someSupport() }
  })
}
