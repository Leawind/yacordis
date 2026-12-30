import assert from 'node:assert/strict'
import net from 'node:net'
import test from 'node:test'

import { connectEndpoint, FrameReader, MAX_FRAME_BYTES, writeFrame } from '../dist/protocol.mjs'

function encodeFrame(header: Record<string, unknown>, binary: Buffer = Buffer.alloc(0)): Buffer {
  const chunks: Buffer[] = []
  writeFrame(
    {
      write(chunk: Buffer | Uint8Array | string) {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
        return true
      },
    },
    header,
    binary,
  )
  return Buffer.concat(chunks)
}

function makePattern(len: number): Buffer {
  const buf = Buffer.allocUnsafe(len)
  for (let i = 0; i < len; i++) {
    buf[i] = i % 251
  }
  return buf
}

test('round-trips frames across the 64 KiB inline binary threshold', () => {
  const sizes = [0, 16, 65535, 65536, 65537, 131072]
  for (const size of sizes) {
    const payload = makePattern(size)
    const wire = encodeFrame({ type: 'test', size }, payload)
    const reader = new FrameReader()
    const frames = reader.push(wire)
    assert.equal(frames.length, 1)
    assert.deepEqual(frames[0]?.header, { type: 'test', size })
    assert.deepEqual(frames[0]?.binary, payload)
  }
})

test('handles 1-byte fragmented streams and coalesced multi-frame chunks', () => {
  const f1 = encodeFrame({ seq: 1 }, makePattern(12))
  const f2 = encodeFrame({ seq: 2 }, makePattern(300))
  const f3 = encodeFrame({ seq: 3 })
  const combined = Buffer.concat([f1, f2, f3])

  // Fragmented 1 byte at a time.
  const fragReader = new FrameReader()
  const fragFrames = []
  for (let i = 0; i < combined.byteLength; i++) {
    fragFrames.push(...fragReader.push(combined.subarray(i, i + 1)))
  }
  assert.equal(fragFrames.length, 3)
  assert.deepEqual(fragFrames.map((f) => f.header), [{ seq: 1 }, { seq: 2 }, { seq: 3 }])
  assert.deepEqual(fragFrames[1]?.binary, makePattern(300))

  // Coalesced single chunk.
  const coalReader = new FrameReader()
  const coalFrames = coalReader.push(combined)
  assert.equal(coalFrames.length, 3)
  assert.deepEqual(coalFrames[0]?.binary, makePattern(12))
  assert.equal(coalFrames[2]?.binary.byteLength, 0)
  assert.equal(coalReader.push(Buffer.alloc(0)).length, 0)
})

test('rejects oversized and inconsistent frame lengths', () => {
  const wire = encodeFrame({ ok: true }, Buffer.from('payload'))
  const smallReader = new FrameReader(4)
  assert.throws(() => smallReader.push(wire), /exceeds limit/)

  const dynamicReader = new FrameReader(4)
  dynamicReader.setMaxBytes(1024)
  assert.equal(dynamicReader.maxBytes, 1024)
  const decoded = dynamicReader.push(wire)
  assert.equal(decoded.length, 1)
  assert.equal(decoded[0]?.binary.toString('utf8'), 'payload')
  assert.throws(() => dynamicReader.setMaxBytes(0), /positive integer/)

  const badPrefix = Buffer.alloc(8)
  badPrefix.writeUInt32BE(4, 0)
  badPrefix.writeUInt32BE(8, 4)
  const reader = new FrameReader(MAX_FRAME_BYTES)
  assert.throws(() => reader.push(badPrefix), /exceeds total length/)

  for (const rawHeader of ['"hello"', '123', '[]', 'null']) {
    const jsonBuf = Buffer.from(rawHeader, 'utf8')
    const frame = Buffer.allocUnsafe(8 + jsonBuf.byteLength)
    frame.writeUInt32BE(jsonBuf.byteLength, 0)
    frame.writeUInt32BE(jsonBuf.byteLength, 4)
    jsonBuf.copy(frame, 8)
    assert.throws(() => new FrameReader().push(frame), /must be a JSON object/)
  }
})

test('connectEndpoint validates endpoints and connects over loopback TCP', async () => {
  await assert.rejects(() => connectEndpoint('http://127.0.0.1:80'), /unsupported IPC endpoint/)
  await assert.rejects(() => connectEndpoint('tcp://127.0.0.1'), /invalid TCP IPC endpoint/)
  await assert.rejects(() => connectEndpoint('tcp://:8080'), /invalid TCP IPC host/)
  await assert.rejects(() => connectEndpoint('unix://'), /invalid Unix IPC endpoint/)
  await assert.rejects(() => connectEndpoint('tcp://127.0.0.1:0'), /invalid TCP IPC port/)
  await assert.rejects(() => connectEndpoint('tcp://127.0.0.1:70000'), /invalid TCP IPC port/)

  const server = net.createServer()
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
  const address = server.address() as net.AddressInfo
  try {
    const client = await connectEndpoint(`tcp://127.0.0.1:${address.port}`)
    client.destroy()
  } finally {
    await new Promise<void>((resolve, reject) => {
      server.close((err) => (err ? reject(err) : resolve()))
    })
  }
})
