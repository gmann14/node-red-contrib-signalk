import assert from 'node:assert/strict'
import sinon from 'sinon'
import { Client } from '@signalk/client'
import { createRED } from './helpers/red-mock.js'
import registerConfigClient from '../dist/config-client.js'
import registerSubscribe from '../dist/signalk-subscribe.js'

const PATH = 'environment.depth.belowSurface'

describe('config-client (standalone)', () => {
  let server, nodes, registeredTypes

  beforeEach(() => {
    sinon.stub(Client.prototype, 'connect').resolves()
    sinon.stub(Client.prototype, 'subscribe')

    nodes = {}
    const red = createRED(nodes)
    registeredTypes = red.registeredTypes
    registerConfigClient(red.RED)
    registerSubscribe(red.RED)

    server = {
      credentials: {},
      emit: (event, ...args) => server._trigger(event, ...args),
      removeListener: sinon.stub()
    }
    registeredTypes['signalk-client'].call(server, {
      id: 'server-id',
      hostname: '127.0.0.1',
      port: 3000
    })
    nodes['server-id'] = server
  })

  afterEach(() => {
    sinon.restore()
  })

  function delta(path = PATH) {
    return {
      context: 'vessels.self',
      updates: [{ $source: 'test', values: [{ path, value: 1 }] }]
    }
  }

  it('sends each delta once after the client reconnects', () => {
    const node = {}
    registeredTypes['signalk-subscribe'].call(node, {
      id: 'n1',
      server: 'server-id',
      context: 'vessels.self',
      path: PATH
    })

    server.client.emit('self', 'vessels.urn:mrn:imo:mmsi:123456789')
    server.client.emit('connect')
    server.client.emit('connect')
    server.client.emit('connect')
    server.client.emit('delta', delta())

    assert.equal(node.send.callCount, 1)
  })

  it('leaves re-sending the subscription on reconnect to the client', () => {
    const cb = sinon.stub()
    server.subscribe('vessels.self', PATH, 1000, [], cb)
    server.subscribe('vessels.self', PATH, 1000, [], cb)

    assert.equal(server.client.subscribe.callCount, 1)
  })

  it('keeps separate callbacks and paths subscribed', () => {
    const a = sinon.stub()
    const b = sinon.stub()
    server.subscribe('vessels.self', PATH, 1000, [], a)
    server.subscribe('vessels.self', 'navigation.position', 1000, [], a)
    server.subscribe('vessels.self', PATH, 1000, [], b)

    server.client.emit('delta', delta())
    server.client.emit('delta', delta('navigation.position'))

    assert.equal(a.callCount, 2)
    assert.equal(b.callCount, 1)
  })

  it('stops delivering on stop and can subscribe again', () => {
    const cb = sinon.stub()
    const onStop = []
    server.subscribe('vessels.self', PATH, 1000, onStop, cb)
    onStop.forEach((f) => f())
    server.client.emit('delta', delta())
    assert.equal(cb.callCount, 0)

    server.subscribe('vessels.self', PATH, 1000, onStop, cb)
    server.client.emit('delta', delta())
    assert.equal(cb.callCount, 1)
  })
})
