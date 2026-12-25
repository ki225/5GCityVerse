import assert from 'node:assert/strict'
import http from 'node:http'
import { once } from 'node:events'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { createFrontendServer, localCaller } from './server.mjs'

const listen = async server => { server.listen(0, '127.0.0.1'); await once(server, 'listening'); return server.address().port }
const caller = (remoteAddress, host) => localCaller({ socket: { remoteAddress }, headers: { host } })
const status = (port, path, headers) => new Promise((done, fail) => {
  http.get({ port, host: '127.0.0.1', path, headers }, response => { response.resume(); done(response.statusCode) }).on('error', fail)
})

test('only a loopback peer and host are local', () => {
  assert.ok(caller('127.0.0.1', 'localhost:5173'))
  assert.ok(caller('::ffff:127.0.0.1', '127.0.0.1:5173'))
  assert.ok(caller('::1', '[::1]:5173'))
  assert.ok(!caller('192.0.2.1', 'localhost:5173'))
  assert.ok(!caller('127.0.0.1', 'attacker.example'))
  assert.ok(!caller('127.0.0.1', 'localhost.attacker.example'))
  assert.ok(!caller(undefined, undefined))
})

test('proxy and upgrade reject a foreign host', async t => {
  let forwarded = 0
  const backend = http.createServer((request, response) => { forwarded++; response.end() })
  backend.on('upgrade', (request, socket) => { forwarded++; socket.destroy() })
  const server = createFrontendServer({ directory: fileURLToPath(new URL('./src', import.meta.url)),backend:'http://127.0.0.1:' + await listen(backend) })
  const port = await listen(server)
  t.after(() => { server.close(); backend.close() })
  assert.equal(await status(port, '/api/system/health', { host: 'attacker.example' }), 403)
  await assert.rejects(status(port, '/api/system/stream', { host: 'attacker.example', connection: 'Upgrade', upgrade: 'websocket' }))
  assert.equal(forwarded, 0)
  assert.equal(await status(port, '/api/system/health'), 200)
  assert.equal(await status(port, '/api/system/live', { host: 'attacker.example' }), 200)
  assert.equal(forwarded, 2)
})
