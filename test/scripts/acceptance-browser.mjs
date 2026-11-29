import { spawn } from 'node:child_process'
import { once } from 'node:events'
import { createWriteStream } from 'node:fs'
import { readFile, mkdtemp, rm } from 'node:fs/promises'
import { createServer } from 'node:http'
import { join } from 'node:path'

const [rpcUrl, token, output] = process.argv.slice(2)
const javascript = await readFile('target/acceptance-browser/main.js')
const page = '<!doctype html><meta charset="utf-8"><title>Authenticated RPC acceptance</title>' +
  '<main>Spindel RPC acceptance</main><script src="/js/main.js"></script>'
const http = createServer((request, response) => {
  if (request.url === '/') {
    response.writeHead(200, { 'Content-Type': 'text/html' })
    response.end(page)
  } else if (request.url === '/js/main.js') {
    response.writeHead(200, { 'Content-Type': 'text/javascript' })
    response.end(javascript)
  } else {
    response.writeHead(404).end()
  }
})
http.listen(0, '127.0.0.1')
await once(http, 'listening')
const profile = await mkdtemp(join(output, 'chromium-'))
const browser = spawn(process.env.CHROMIUM ?? 'google-chrome', [
  '--headless', '--no-sandbox', '--disable-gpu', '--disable-background-networking',
  '--disable-dev-shm-usage', '--no-first-run', '--remote-debugging-port=0',
  '--user-data-dir=' + profile, 'about:blank'
], { stdio: ['ignore', 'ignore', 'pipe'] })
browser.stderr.pipe(createWriteStream(join(output, 'chromium.log')))
const browserExited = once(browser, 'exit')
browserExited.catch(() => {})
let socket
try {
  const address = await new Promise((resolve, reject) => {
    let stderr = ''
    browser.stderr.on('data', chunk => {
      stderr = (stderr + chunk).slice(-4000)
      const match = stderr.match(/DevTools listening on (ws:\/\/127\.0\.0\.1:\d+)\//)
      if (match) resolve(match[1].replace(/^ws:/, 'http:'))
    })
    browser.once('error', reject)
    browser.once('exit', () => reject(new Error(stderr)))
  })
  const tabs = await (await fetch(address + '/json/list')).json()
  socket = new WebSocket(tabs.find(tab => tab.type === 'page').webSocketDebuggerUrl)
  await once(socket, 'open')
  const requests = new Map()
  const errors = []
  let nextId = 0
  const loaded = new Set()
  const loadWaiters = new Map()
  socket.addEventListener('message', ({ data }) => {
    const message = JSON.parse(data)
    if (message.method === 'Page.lifecycleEvent' && message.params.name === 'load') {
      const id = message.params.loaderId
      loaded.add(id)
      loadWaiters.get(id)?.()
    }
    if (message.method === 'Runtime.exceptionThrown') {
      errors.push(message.params.exceptionDetails.exception?.description ??
        message.params.exceptionDetails.text)
    }
    const request = requests.get(message.id)
    if (request) {
      requests.delete(message.id)
      if (message.error) request.reject(new Error(JSON.stringify(message.error)))
      else request.resolve(message.result)
    }
  })
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    const id = ++nextId
    requests.set(id, { resolve, reject })
    socket.send(JSON.stringify({ id, method, params }))
  })
  await send('Runtime.enable')
  await send('Page.enable')
  await send('Page.setLifecycleEventsEnabled', { enabled: true })
  const { loaderId, errorText } = await send('Page.navigate', {
    url: 'http://127.0.0.1:' + http.address().port + '/'
  })
  if (errorText || !loaderId) throw new Error(errorText ?? 'Missing page loader')
  if (!loaded.has(loaderId)) await new Promise(resolve => loadWaiters.set(loaderId, resolve))
  const result = await send('Runtime.evaluate', {
    expression: 'org.replikativ.spindel.distributed.acceptance_client.run(' +
      JSON.stringify(rpcUrl) + ',' + JSON.stringify(token) + ')',
    awaitPromise: true,
    returnByValue: true
  })
  if (result.exceptionDetails) errors.push(result.exceptionDetails.exception?.description)
  if (errors.length) throw new Error(errors.join('\n'))
  if (result.result.value !== 'CLIENT-OK') throw new Error(result.result.value)
  const version = await send('Browser.getVersion')
  console.log(version.product, result.result.value)
} finally {
  socket?.close()
  browser.kill()
  await browserExited.catch(() => {})
  http.closeAllConnections()
  http.close()
  await rm(profile, { recursive: true, force: true })
}
