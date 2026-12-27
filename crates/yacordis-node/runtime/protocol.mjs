// Binary-safe length-prefixed framing for the yacordis IPC wire protocol.
// Layout (big-endian): u32 totalLen, u32 jsonLen, utf8 JSON, optional binary.

import net from 'node:net'

export const PROTOCOL_VERSION = 1
export const MAX_FRAME_BYTES = 64 * 1024 * 1024

const EMPTY_BUFFER = Buffer.alloc(0)

export function connectEndpoint(endpoint) {
  return new Promise((resolve, reject) => {
    let socket
    if (endpoint.startsWith('tcp://')) {
      const rest = endpoint.slice('tcp://'.length)
      const colon = rest.lastIndexOf(':')
      if (colon === -1) {
        reject(new Error(`invalid TCP IPC endpoint: ${endpoint}`))
        return
      }
      const host = rest.slice(0, colon)
      const port = Number(rest.slice(colon + 1))
      if (!Number.isInteger(port) || port <= 0 || port > 65535) {
        reject(new Error(`invalid TCP IPC port in endpoint: ${endpoint}`))
        return
      }
      socket = net.createConnection({ host, port })
      socket.setNoDelay(true)
    } else if (endpoint.startsWith('unix://')) {
      const socketPath = endpoint.slice('unix://'.length)
      socket = net.createConnection({ path: socketPath })
    } else {
      reject(new Error(`unsupported IPC endpoint scheme: ${endpoint}`))
      return
    }

    const onError = (err) => {
      socket.off('connect', onConnect)
      reject(err)
    }
    const onConnect = () => {
      socket.off('error', onError)
      resolve(socket)
    }
    socket.once('error', onError)
    socket.once('connect', onConnect)
  })
}

export class FrameReader {
  #chunks = []
  #buffered = 0
  #maxBytes

  constructor(maxBytes = MAX_FRAME_BYTES) {
    this.#maxBytes = maxBytes
  }

  push(chunk) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
    if (buf.byteLength === 0) return []
    this.#chunks.push(buf)
    this.#buffered += buf.byteLength

    const frames = []
    while (this.#buffered >= 8) {
      const prefix = this.#peek(8)
      const totalLen = prefix.readUInt32BE(0)
      const jsonLen = prefix.readUInt32BE(4)
      if (totalLen > this.#maxBytes) {
        throw new Error(`IPC frame length ${totalLen} exceeds limit ${this.#maxBytes}`)
      }
      if (jsonLen > totalLen) {
        throw new Error(`IPC frame json length ${jsonLen} exceeds total length ${totalLen}`)
      }
      if (this.#buffered < 8 + totalLen) {
        break
      }

      this.#consume(8)
      const jsonBuf = this.#consume(jsonLen)
      const binLen = totalLen - jsonLen
      const binary = binLen > 0 ? this.#consume(binLen) : EMPTY_BUFFER
      const header = JSON.parse(jsonBuf.toString('utf8'))
      frames.push({ header, binary })
    }
    return frames
  }

  #peek(length) {
    if (this.#chunks[0].byteLength >= length) {
      return this.#chunks[0].subarray(0, length)
    }
    const out = Buffer.allocUnsafe(length)
    let copied = 0
    for (const chunk of this.#chunks) {
      const take = Math.min(chunk.byteLength, length - copied)
      chunk.copy(out, copied, 0, take)
      copied += take
      if (copied === length) break
    }
    return out
  }

  #consume(length) {
    if (length === 0) return EMPTY_BUFFER
    if (this.#chunks[0].byteLength === length) {
      this.#buffered -= length
      return this.#chunks.shift()
    }
    if (this.#chunks[0].byteLength > length) {
      const head = this.#chunks[0]
      const slice = head.subarray(0, length)
      this.#chunks[0] = head.subarray(length)
      this.#buffered -= length
      return slice
    }

    const out = Buffer.allocUnsafe(length)
    let copied = 0
    while (copied < length) {
      const head = this.#chunks[0]
      const need = length - copied
      if (head.byteLength <= need) {
        head.copy(out, copied)
        copied += head.byteLength
        this.#chunks.shift()
      } else {
        head.copy(out, copied, 0, need)
        this.#chunks[0] = head.subarray(need)
        copied += need
      }
    }
    this.#buffered -= length
    return out
  }
}

export function writeFrame(socket, header, binary = EMPTY_BUFFER) {
  const jsonBuf = Buffer.from(JSON.stringify(header), 'utf8')
  const binBuf = binary
    ? (Buffer.isBuffer(binary) ? binary : Buffer.from(binary.buffer ?? binary, binary.byteOffset ?? 0, binary.byteLength))
    : EMPTY_BUFFER
  const totalLen = jsonBuf.byteLength + binBuf.byteLength
  const prefix = Buffer.allocUnsafe(8)
  prefix.writeUInt32BE(totalLen, 0)
  prefix.writeUInt32BE(jsonBuf.byteLength, 4)

  if (binBuf.byteLength === 0) {
    socket.write(Buffer.concat([prefix, jsonBuf]))
  } else if (binBuf.byteLength <= 65536) {
    socket.write(Buffer.concat([prefix, jsonBuf, binBuf]))
  } else {
    socket.write(prefix)
    socket.write(jsonBuf)
    socket.write(binBuf)
  }
}
