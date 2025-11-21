import { Hono } from 'hono'
import { serve } from '@hono/node-server'
import { NativeWebrtcUnreliableServer } from '../bindings.js'
import fs from 'node:fs/promises'
import path from 'node:path'
import { fileURLToPath } from 'node:url'

const __dirname = path.dirname(fileURLToPath(import.meta.url))

const app = new Hono()

app.get('/', async (c) => {
	const htmlPath = path.join(__dirname, 'integration.html')
	const html = await fs.readFile(htmlPath, 'utf-8')
	return c.html(html)
})

const rtcServer = await NativeWebrtcUnreliableServer.create('0.0.0.0:9000', '127.0.0.1:9000', (ev, str, buf) => {
	switch (ev) {
		case 0: {
			console.log(`Received message from ${str}:`, buf)
			rtcServer.send(str, buf!)
			break
		}
		case 1 /* Error Event */: {
			console.error(str)
			break
		}
		case 2 /* Close Event */: {
			console.log(`Connection closed`)
			break
		}
	}
})

app.post('/new_rtc_session', async (c) => {
	const body = await c.req.arrayBuffer()
	const response = await rtcServer.accept(Buffer.from(body))
	return c.text(response)
})

serve({
	fetch: app.fetch,
	port: 9000,
})
