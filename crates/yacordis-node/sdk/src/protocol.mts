// Binary-safe length-prefixed framing for the yacordis IPC wire protocol.
// Layout (big-endian): u32 totalLen, u32 jsonLen, utf8 JSON, optional binary.

import net from 'node:net'

export const PROTOCOL_VERSION = 2 as const
export const MAX_FRAME_BYTES = 64 * 1024 * 1024

export type WireHeader = Record<string, unknown>

export interface WireFrame<H extends WireHeader = WireHeader> {
  header: H
  binary: Buffer
}

export type BinaryInput = Uint8Array | ArrayBufferView | ArrayBuffer

const EMPTY_BUFFER = Buffer.alloc(0)
const INLINE_BINARY_LIMIT = 65536

export function connectEndpoint(endpoint: string): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    let socket: net.Socket
    if (endpoint.startsWith('tcp://')) {
      const rest = endpoint.slice('tcp://'.length)
      const colon = rest.lastIndexOf(':')
      if (colon === -1) {
        reject(new Error(`invalid TCP IPC endpoint: ${endpoint}`))
        return
      }
      const host = rest.slice(0, colon)
      const port = Number(rest.slice(colon + 1))
      if (!host) {
        reject(new Error(`invalid TCP IPC host in endpoint: ${endpoint}`))
        return
      }
      if (!Number.isInteger(port) || port <= 0 || port > 65535) {
        reject(new Error(`invalid TCP IPC port in endpoint: ${endpoint}`))
        return
      }
      socket = net.createConnection({ host, port })
      socket.setNoDelay(true)
    } else if (endpoint.startsWith('unix://')) {
      const socketPath = endpoint.slice('unix://'.length)
      if (!socketPath) {
        reject(new Error(`invalid Unix IPC endpoint: ${endpoint}`))
        return
      }
      socket = net.createConnection({ path: socketPath })
    } else {
      reject(new Error(`unsupported IPC endpoint scheme: ${endpoint}`))
      return
    }

    const onError = (err: Error) => {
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
  #chunks: Buffer[] = []
  #buffered = 0
  #maxBytes: number

  constructor(maxBytes: number = MAX_FRAME_BYTES) {
    this.#maxBytes = maxBytes
  }

  get maxBytes(): number {
    return this.#maxBytes
  }

  setMaxBytes(maxBytes: number): void {
    if (!Number.isInteger(maxBytes) || maxBytes <= 0) {
      throw new RangeError(`maxBytes must be a positive integer, got ${maxBytes}`)
    }
    this.#maxBytes = maxBytes
  }

  push(chunk: Buffer | Uint8Array): WireFrame[] {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
    if (buf.byteLength === 0) return []
    this.#chunks.push(buf)
    this.#buffered += buf.byteLength

    const frames: WireFrame[] = []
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
      const header = JSON.parse(jsonBuf.toString('utf8')) as unknown
      if (typeof header !== 'object' || header === null || Array.isArray(header)) {
        throw new Error('IPC frame header must be a JSON object')
      }
      frames.push({ header: header as WireHeader, binary })
    }
    return frames
  }

  #peek(length: number): Buffer {
    const first = this.#chunks[0]
    if (first && first.byteLength >= length) {
      return first.subarray(0, length)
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

  #consume(length: number): Buffer {
    if (length === 0) return EMPTY_BUFFER
    const first = this.#chunks[0]
    if (!first) {
      return EMPTY_BUFFER
    }
    if (first.byteLength === length) {
      this.#buffered -= length
      return this.#chunks.shift() ?? EMPTY_BUFFER
    }
    if (first.byteLength > length) {
      const slice = first.subarray(0, length)
      this.#chunks[0] = first.subarray(length)
      this.#buffered -= length
      return slice
    }

    const out = Buffer.allocUnsafe(length)
    let copied = 0
    while (copied < length) {
      const head = this.#chunks[0]
      if (!head) break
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
    this.#buffered -= copied
    return out
  }
}

function toBuffer(binary?: BinaryInput): Buffer {
  if (!binary) return EMPTY_BUFFER
  if (Buffer.isBuffer(binary)) return binary
  if (ArrayBuffer.isView(binary)) {
    return Buffer.from(binary.buffer, binary.byteOffset, binary.byteLength)
  }
  return Buffer.from(binary)
}

export function writeFrame(
  socket: Pick<net.Socket, 'write'>,
  header: WireHeader,
  binary?: BinaryInput,
): void {
  const jsonBuf = Buffer.from(JSON.stringify(header), 'utf8')
  const binBuf = toBuffer(binary)
  const totalLen = jsonBuf.byteLength + binBuf.byteLength
  const prefix = Buffer.allocUnsafe(8)
  prefix.writeUInt32BE(totalLen, 0)
  prefix.writeUInt32BE(jsonBuf.byteLength, 4)

  if (binBuf.byteLength === 0) {
    socket.write(Buffer.concat([prefix, jsonBuf]))
  } else if (binBuf.byteLength <= INLINE_BINARY_LIMIT) {
    socket.write(Buffer.concat([prefix, jsonBuf, binBuf]))
  } else {
    socket.write(prefix)
    socket.write(jsonBuf)
    socket.write(binBuf)
  }
}
