import http from 'node:http'
import https from 'node:https'
import { fileURLToPath } from 'node:url'
import { resolve } from 'node:path'
import api from './src/services/apiPaths.json' with { type: 'json' }
import sirv from 'sirv'

const pathname = url => url?.split('?', 1)[0]
const API_PATH = /^\/api\//
const LOCAL_PEER = /^(::1|(::ffff:)?127\.\d+\.\d+\.\d+)$/i
const LOCAL_HOST = /^(localhost|127(\.\d{1,3}){3}|\[::1\])(:\d{1,5})?$/i
export const localCaller = request => LOCAL_PEER.test(request.socket.remoteAddress ?? '') && LOCAL_HOST.test(request.headers.host ?? '')
const localHost = host => ['127.0.0.1', 'localhost', '[::1]'].includes(host)
function controlTransport(request, target) {
  if (target.protocol !== 'https:' && !localHost(target.hostname)) return false
  if (request.socket.encrypted) return true
  if (!['127.0.0.1', '::1', '::ffff:127.0.0.1'].includes(request.socket.remoteAddress)) return false
  if (Object.keys(request.headers).some(k => ['forwarded','via','x-real-ip'].includes(k) || k.startsWith('x-forwarded-'))) return false
  const host = request.headers.host
  return /^(localhost|127\.0\.0\.1|\[::1\])(:\d+)?$/.test(host) &&
    (!request.headers.origin || request.headers.origin === 'http://' + host)
}

function isIterationControl(url) {
  try { return decodeURIComponent(url.pathname) === api.iterationControl }
  catch { return false }
}

export const capabilityRequest = (method, url) => method === 'GET' && pathname(url) === api.capabilities
const readinessRequest = (method, url) => method === 'GET' && pathname(url) === api.readiness
const roundCommand = (method, url) => method === 'POST' && [api.retryDecision, api.end, api.start, api.submitScenario].includes(pathname(url))
const bootstrapRequest = (method, url) =>
  (method === 'GET' && pathname(url) === api.bootstrapStatus) || (method === 'POST' && pathname(url) === api.startBootstrap)
/** One production server for local use and deployment; no Vite development runtime. */
export function createFrontendServer({ directory = fileURLToPath(new URL('./dist', import.meta.url)), backend = 'http://127.0.0.1:8000' } = {}) {
  const target = new URL(backend)
  if (!['http:', 'https:'].includes(target.protocol) || target.username || target.password || target.search || target.hash || target.pathname !== '/') throw new Error('Backend must be an HTTP(S) origin')
  const transport = target.protocol === 'https:' ? https : http
  const assets = sirv(directory, { etag: true, setHeaders: (response, pathname) => {
    response.setHeader('Cache-Control', /[/\\]assets[/\\]/.test(pathname) ? 'public,max-age=31536000,immutable' : 'no-cache')
    response.setHeader('X-Content-Type-Options', 'nosniff')
  } })
  const server = http.createServer((request, response) => {
    if (API_PATH.test(request.url ?? '')) {
      if (!localCaller(request) && !(request.method === 'GET' && pathname(request.url) === '/api/system/live')) {
        response.writeHead(403, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); response.end('{"error":"ACCESS_DENIED"}'); return
      }
      const destination = new URL(request.url, target)
      if (isIterationControl(destination) && !controlTransport(request, target)) {
        response.writeHead(403, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' })
        response.end('{"error":"scenario.secure_control_required"}')
        return
      }
      const isCapability = capabilityRequest(request.method, request.url)
      let deadline
      // Five-second polls can coincide with the ASGI server closing idle connections.
      const upstream = transport.request(destination, { agent: false, method: request.method, headers: { ...request.headers, host: target.host, connection: 'close' } }, result => {
        response.writeHead(result.statusCode ?? 502, result.headers); result.pipe(response)
      })
      if (isCapability) deadline = setTimeout(() => {
        if (!response.headersSent) { response.writeHead(504, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); response.end('{"error":"AI_CAPABILITIES_TIMEOUT"}') }
        else response.destroy()
        upstream.destroy()
      }, 180000)
      else if (roundCommand(request.method, request.url)) {
        // The backend bounds each observation, model and handoff stage.
        upstream.setTimeout(0)
      }
      else if (request.method === 'POST' && pathname(request.url) === api.reconcileStartup) {
        upstream.setTimeout(15 * 60 * 1000, () => upstream.destroy())
      }
      else if (bootstrapRequest(request.method, request.url)) {
        // POST reconciles successive targets, each with its own deadline.
        upstream.setTimeout(request.method === 'POST' ? 0 : 15 * 60 * 1000, () => upstream.destroy())
      }
      else upstream.setTimeout(readinessRequest(request.method, request.url) ? 185000 : 35000, () => upstream.destroy())
      response.on('close', () => { clearTimeout(deadline); upstream.destroy() })
      upstream.on('error', () => { if (response.writableEnded) return; if (!response.headersSent) { response.writeHead(502, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' }); response.end('{"error":"ONPREM_BACKEND_UNAVAILABLE"}') } else response.destroy() })
      request.on('aborted', () => upstream.destroy()); request.pipe(upstream); return
    }
    if (!['GET', 'HEAD'].includes(request.method ?? '')) { response.writeHead(405); response.end(); return }
    assets(request, response, () => {
      if (/\.[A-Za-z0-9]+(?:\?|$)/.test(request.url ?? '')) { response.writeHead(404); response.end(); return }
      request.url = '/index.html'; assets(request, response, () => { response.writeHead(503); response.end('Build the frontend before starting the server.') })
    })
  })
  server.on('upgrade', (request, socket, head) => {
    if (pathname(request.url) !== api.stream || !localCaller(request)) { socket.destroy(); return }
    const upstream = transport.request(new URL(request.url, target), { headers: { ...request.headers, host: target.host } })
    upstream.on('upgrade', (result, peer, peerHead) => {
      socket.write('HTTP/1.1 101 Switching Protocols\r\n' + Object.entries(result.headers).map(([key, value]) => key + ': ' + value).join('\r\n') + '\r\n\r\n')
      if (peerHead.length) socket.write(peerHead)
      if (head.length) peer.write(head)
      peer.on('error', () => socket.destroy()); socket.on('error', () => peer.destroy())
      peer.on('close', () => socket.destroy()); socket.on('close', () => peer.destroy())
      peer.pipe(socket); socket.pipe(peer)
    })
    upstream.on('response', () => socket.destroy()); upstream.on('error', () => socket.destroy()); upstream.end()
  })
  return server
}
if (process.argv[1] && fileURLToPath(import.meta.url) === resolve(process.argv[1])) {
  const port = Number(process.env.PORT || 5173), host = process.env.FRONTEND_HOST || '127.0.0.1'
  if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error('Invalid frontend port')
  const server = createFrontendServer({ backend: process.env.CITYVERSE_BACKEND_URL || 'http://127.0.0.1:8000' })
  server.listen(port, host, () => process.stdout.write('5GCityVerse on-prem: http://' + host + ':' + port + '\n'))
  process.on('SIGINT', () => server.close()); process.on('SIGTERM', () => server.close())
}
