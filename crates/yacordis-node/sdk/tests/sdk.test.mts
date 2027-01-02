import assert from 'node:assert/strict'
import fs from 'node:fs'
import path from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'

import {
  Context,
  type ContextFiber,
  type FiberState,
  type InjectDeclaration,
  logLevel,
  normalizeComponent,
  normalizeInject,
  type RawWireFrame,
  type RuntimeBridge,
  Service,
  type StandardSchemaV1,
  validateConfig,
} from '#sdk-runtime'

interface RecordedCall {
  op: string
  params: Record<string, unknown>
  ctxId: number
  binary?: Uint8Array
}

class MockRuntime implements RuntimeBridge {
  calls: RecordedCall[] = []
  disposedHandles: number[] = []
  disposedFibers: number[] = []
  handlers = new Map<string, (args: unknown, caller?: Context) => unknown>()
  endpoints = new Map<string, (args: unknown) => unknown>()
  services = new Map<string, unknown>()
  #nextHandle = 1
  #nextRpc = 1
  #nextCtx = 2
  #nextCb = 1
  callbacks = new Map<number, unknown>()

  nextHandleId(): number {
    return this.#nextHandle++
  }

  nextRpcId(): string {
    return String(this.#nextRpc++)
  }

  nextContextId(): number {
    const id = this.#nextCtx
    this.#nextCtx += 2
    return id
  }

  currentCaller(): Context | undefined {
    return undefined
  }

  registerCallback(entry: unknown): number {
    const id = this.#nextCb++
    this.callbacks.set(id, entry)
    return id
  }

  async callRaw(
    op: string,
    params: Record<string, unknown>,
    ctxId: number,
    binary?: Uint8Array,
  ): Promise<RawWireFrame> {
    this.calls.push({ op, params, ctxId, binary })
    if (op === 'blob_read') {
      const ref = params.reference as { $blob: number }
      if (ref.$blob === 99) {
        return { header: { value: { found: false } }, binary: Buffer.alloc(0) }
      }
      return { header: { value: { found: true } }, binary: Buffer.from([10, 20, 30]) }
    }
    return { header: { value: undefined }, binary: Buffer.alloc(0) }
  }

  async call(
    op: string,
    params: Record<string, unknown>,
    ctxId: number,
    binary?: Uint8Array,
  ): Promise<unknown> {
    this.calls.push({ op, params, ctxId, binary })
    if (op === 'set') {
      if (typeof params.rpc_callback_id === 'number') {
        const listener = this.callbacks.get(params.rpc_callback_id) as (args: unknown, caller?: Context) => unknown
        this.endpoints.set(String(params.name), listener)
      } else {
        this.endpoints.delete(String(params.name))
      }
      this.services.set(String(params.name), params.value)
      return undefined
    }
    if (op === 'get') {
      const name = String(params.name)
      return this.services.has(name)
        ? { found: true, value: this.services.get(name) }
        : { found: false }
    }
    if (op === 'has') {
      return this.services.has(String(params.name))
    }
    if (op === 'bail' || op === 'serial') {
      const handler = this.handlers.get(String(params.name))
      if (!handler) return { bailed: false }
      const value = await handler(params.args)
      return value === undefined ? { bailed: false } : { bailed: true, value }
    }
    if (op === 'parallel') {
      const handler = this.handlers.get(String(params.name))
      if (handler) await handler(params.args)
      return undefined
    }
    if (op === 'call_rpc' || op === 'call_rpc_positional') {
      const endpoint = this.endpoints.get(String(params.service))
      if (endpoint) {
        const reply = await endpoint(params) as { ok: boolean; value?: unknown; error?: string }
        if (!reply.ok) throw new Error(reply.error)
        return reply.value
      }
      return {
        service: params.service,
        method: params.method,
        args: params.args,
      }
    }
    if (op === 'blob_write') {
      return { $blob: 7, len: binary?.byteLength ?? 0 }
    }
    if (op === 'blob_release') {
      return true
    }
    return undefined
  }

  async callOptimistic(
    op: string,
    params: Record<string, unknown>,
    ctxId: number,
  ): Promise<unknown> {
    if (op === 'on') {
      const cb = this.callbacks.get(Number(params.callback_id)) as (args: unknown) => unknown
      this.handlers.set(String(params.name), cb)
    }
    return await this.call(op, params, ctxId)
  }

  async disposeHandle(handleId: number): Promise<boolean> {
    this.disposedHandles.push(handleId)
    return true
  }

  async disposeFiber(handleId: number): Promise<boolean> {
    this.disposedFibers.push(handleId)
    return true
  }

  async updateFiber(_handleId: number, _config: unknown): Promise<void> {}
  async setFiberInject(_handleId: number, _deps: InjectDeclaration): Promise<void> {}
  async fiberState(_handleId: number): Promise<FiberState> {
    return 'active'
  }
}

function makeTestContext(runtime: MockRuntime): Context {
  const controller = new AbortController()
  const fiber: ContextFiber = {
    signal: controller.signal,
    middleware: () => {
      throw new Error('unused')
    },
    onUpdate: () => {
      throw new Error('unused')
    },
    setInject: async () => {},
  }
  return (Context as unknown as { _create(r: RuntimeBridge, id: number, f: ContextFiber): Context })
    ._create(runtime, 1, fiber)
}

test('normalizeInject handles all accepted shapes and rejects invalid input', () => {
  assert.deepEqual(normalizeInject(null), { required: [], optional: [] })
  assert.deepEqual(normalizeInject(undefined), { required: [], optional: [] })
  assert.deepEqual(normalizeInject(['db', 'cache']), { required: ['db', 'cache'], optional: [] })
  assert.deepEqual(normalizeInject({ required: ['db'], optional: ['metrics'] }), {
    required: ['db'],
    optional: ['metrics'],
  })
  assert.deepEqual(normalizeInject({ db: true, cache: false, logger: {} }), {
    required: ['db', 'logger'],
    optional: ['cache'],
  })
  assert.deepEqual(
    normalizeInject({ a: null, b: undefined, c: { required: false }, d: { required: true } }),
    {
      required: ['d'],
      optional: ['a', 'b', 'c'],
    },
  )
  assert.throws(() => normalizeInject({ bad: { required: 'foo' } }), TypeError)
  assert.throws(() => normalizeInject('db' as unknown as InjectDeclaration), TypeError)
})

test('normalizeComponent handles module, object, function, and class shapes', async () => {
  const runtime = new MockRuntime()
  const ctx = makeTestContext(runtime)

  const modShape = normalizeComponent({
    name: 'mod',
    inject: ['db'],
    provides: ['svc'],
    apply: (_c: Context, cfg: { v: number }) => cfg.v + 1,
  })
  assert.deepEqual(modShape.manifest, {
    name: 'mod',
    inject: { required: ['db'], optional: [] },
    provides: ['svc'],
  })
  assert.equal(modShape.apply(ctx, { v: 41 }), 42)

  const objShape = normalizeComponent({
    default: {
      name: 'obj',
      apply: () => 'ok',
    },
  })
  assert.equal(objShape.manifest.name, 'obj')
  assert.equal(objShape.apply(ctx, null), 'ok')

  const fnShape = normalizeComponent(function myFn(_c: Context, cfg: string) {
    return cfg.toUpperCase()
  })
  assert.equal(fnShape.manifest.name, 'myFn')
  assert.equal(fnShape.apply(ctx, 'hi'), 'HI')

  let initialized = false
  class MyService {
    static name = 'my-svc'
    async [Service.init]() {
      initialized = true
      return 'ready'
    }
  }
  const clsShape = normalizeComponent(MyService)
  assert.equal(await clsShape.apply(ctx, null), 'ready')
  assert.equal(initialized, true)

  assert.throws(() => normalizeComponent(123), TypeError)
  assert.throws(() => normalizeComponent({ provides: 'not-array', apply: () => {} }), TypeError)
  assert.throws(() => normalizeComponent({ provides: [123], apply: () => {} }), TypeError)
})

test('validateConfig supports Standard Schema v1 sync/async and function schemas', async () => {
  assert.deepEqual(await validateConfig(null, { a: 1 }), { a: 1 })

  const syncSchema: StandardSchemaV1<{ n: number }> = {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate(value) {
        if (typeof value === 'object' && value !== null && 'n' in value && typeof value.n === 'number') {
          return { value: { n: value.n * 2 } }
        }
        return {
          issues: [{ message: 'expected number', path: ['nested', { key: 'n' }] }],
        }
      },
    },
  }
  assert.deepEqual(await validateConfig(syncSchema, { n: 21 }), { n: 42 })
  await assert.rejects(
    () => validateConfig(syncSchema, { n: 'bad' }),
    /config validation failed: at `nested\.n`: expected number/,
  )

  const asyncSchema: StandardSchemaV1<string> = {
    '~standard': {
      version: 1,
      vendor: 'test',
      async validate(value) {
        return typeof value === 'string'
          ? { value: value.trim() }
          : { issues: [{ message: 'must be string' }] }
      },
    },
  }
  assert.equal(await validateConfig(asyncSchema, ' ok '), 'ok')
  await assert.rejects(() => validateConfig(asyncSchema, 42), /must be string/)

  assert.equal(await validateConfig(async (v: unknown) => `${String(v)}!`, 'yo'), 'yo!')
})

test('isolate shares by symbol identity and omits the label for a fresh group', () => {
  const runtime = new MockRuntime()
  const ctx = makeTestContext(runtime)
  const sibling = makeTestContext(runtime)
  const group = Symbol('db')
  ctx.isolate('db', group)
  sibling.isolate('db', group)
  ctx.isolate('db', Symbol('db'))
  ctx.isolate('db', Symbol.for('db'))
  sibling.isolate('db', Symbol.for('db'))
  ctx.isolate('db')
  assert.throws(() => ctx.isolate('db', 'db' as unknown as symbol), TypeError)
  assert.throws(() => ctx.isolate('db', null as unknown as symbol), TypeError)
  assert.equal(runtime.calls.length, 6)
  const ids = runtime.calls.map(({ params }) => params.label_id)
  assert.equal(typeof ids[0], 'number')
  assert.equal(ids[0], ids[1])
  assert.equal(ids[3], ids[4])
  assert.equal(new Set([ids[0], ids[2], ids[3], ids[5]]).size, 4)
  assert.deepEqual(runtime.calls.at(-1)?.params, { name: 'db', new_ctx_id: 12 })
})

test('setRpc publishes its callback and metadata in one set per replacement', async () => {
  const runtime = new MockRuntime()
  const ctx = makeTestContext(runtime)
  const service = ctx.service<{ version(): number }>('api')
  for (const version of [1, 2]) {
    runtime.calls.length = 0
    await ctx.setRpc(
      'api',
      {
        version() {
          assert.equal(this.ctx, ctx)
          assert.equal(this.signal, ctx.fiber.signal)
          return version
        },
      },
      { event: 'api/dispatch', metadata: { version } },
    )
    assert.equal(runtime.calls.length, 1)
    const [call] = runtime.calls
    assert.ok(call)
    assert.equal(call.op, 'set')
    assert.equal(call.ctxId, 1)
    assert.deepEqual(call.params, {
      name: 'api',
      value: { version, $rpc: { event: 'api/dispatch', methods: ['version'] } },
      rpc_callback_id: version,
    })
    assert.equal(await service.version(), version)
  }
})

test('service sends positional arguments without consulting a previous publication', async () => {
  const runtime = new MockRuntime()
  const ctx = makeTestContext(runtime)
  const proxy = ctx.service<{ capture(...args: unknown[]): unknown }>('api')
  for (const args of [[[1, 2]], [null], [[]], [], [42], [{ a: 1 }], [1, 2]]) {
    runtime.calls.length = 0
    await proxy.capture(...args)
    assert.deepEqual(runtime.calls.map(c => c.op), ['call_rpc_positional'])
    assert.deepEqual(runtime.calls[0]?.params, { service: 'api', method: 'capture', args })
  }
  runtime.calls.length = 0
  await ctx.callRpc('api', 'capture', [1, 2])
  assert.deepEqual(runtime.calls.map(c => c.op), ['call_rpc'])
  assert.deepEqual(runtime.calls[0]?.params.args, [1, 2])
})

test('Context dispatches optimistic calls, RPC proxies, effects, isolate, and blobs', async () => {
  const runtime = new MockRuntime()
  const ctx = makeTestContext(runtime)

  assert.equal('provide' in ctx, false)
  assert.equal('provideService' in ctx, false)
  await ctx.setRpc('math', {
    add(a: number, b: number) {
      return a + b
    },
    fail() {
      throw new Error('boom')
    },
  })
  const math = ctx.service<{ add(a: number, b: number): number; fail(): void; missing(): void }>('math')
  assert.ok(runtime.calls.some((c) => c.op === 'set' && c.params.name === 'math'))
  assert.equal((math as unknown as Record<string, unknown>).then, undefined)
  assert.equal((math as unknown as Record<string, unknown>).toJSON, undefined)
  assert.equal((math as unknown as Record<string, unknown>).toString, undefined)
  assert.equal((math as unknown as Record<string, unknown>).valueOf, undefined)
  assert.equal((math as unknown as Record<string, unknown>).constructor, undefined)
  assert.equal(await math.add(20, 22), 42)
  assert.equal(runtime.calls.at(-1)?.op, 'call_rpc_positional')
  assert.ok(!runtime.calls.some((c) => c.op === 'serial'))
  await assert.rejects(() => math.fail(), /boom/)
  await assert.rejects(() => math.missing(), /unknown method "missing"/)

  let parallelSeen: unknown = null
  await ctx.on('async-ping', (args) => {
    parallelSeen = args
    return { pong: args }
  })
  assert.deepEqual(await ctx.serial('async-ping', 'hi'), { pong: 'hi' })
  await ctx.parallel('async-ping', 'all')
  assert.equal(parallelSeen, 'all')
  assert.deepEqual(await ctx.callRpc('host-svc', 'mul', [3, 7]), {
    service: 'host-svc',
    method: 'mul',
    args: [3, 7],
  })

  const eff1 = ctx.effect(() => {})
  const eff2 = ctx.effect('labeled', () => {})
  await eff1()
  await eff2()
  assert.equal(runtime.disposedHandles.length, 2)

  ctx.log('warn', 'hello', 'unit')
  ctx.log(logLevel.ERROR, 'err')
  assert.equal(
    runtime.calls.find((c) => c.op === 'log' && c.params.message === 'hello')?.params.level,
    logLevel.WARN,
  )

  const backing = new Uint8Array([0, 1, 2, 3, 4, 5])
  const sub = backing.subarray(2, 5)
  const blobRef = await ctx.writeBlob(sub)
  assert.deepEqual(blobRef, { $blob: 7, len: 3 })
  assert.deepEqual(
    Buffer.from(runtime.calls.find((c) => c.op === 'blob_write')?.binary ?? []),
    Buffer.from([2, 3, 4]),
  )

  // Also accepts Buffer, ArrayBuffer, and DataView.
  await ctx.writeBlob(Buffer.from([9, 8]))
  await ctx.writeBlob(new ArrayBuffer(4))
  await ctx.writeBlob(new DataView(backing.buffer, 1, 2))

  const readOk = await ctx.readBlob(blobRef)
  assert.deepEqual(readOk, new Uint8Array([10, 20, 30]))
  assert.equal(await ctx.readBlob({ $blob: 99, len: 0 }), undefined)
  await assert.rejects(() => ctx.writeBlob('bad' as unknown as Uint8Array), TypeError)

  const isolated = ctx.isolate('db')
  await isolated.has('db')
  assert.equal(runtime.calls.find((c) => c.op === 'has')?.ctxId, 2)

  // Awaiting disposables and fiber handles must resolve cleanly without
  // infinite thenable unwrapping.
  const off = await ctx.on('ping', () => {})
  assert.equal(await off(), true)
  const fiberHandle = await ctx.use({ apply: () => {} })
  assert.equal(await fiberHandle.state(), 'active')
  assert.equal(await fiberHandle.dispose(), true)
})

test('emitted dist/sdk.d.mts strips internal symbols and Node Buffer references', () => {
  const selfDir = path.dirname(fileURLToPath(import.meta.url))
  const dts = fs.readFileSync(path.join(selfDir, '../dist/sdk.d.mts'), 'utf8')
  const codeOnly = dts.replace(/\/\*\*[\s\S]*?\*\//g, '')
  assert.ok(!/\bBuffer\b/.test(codeOnly), 'public sdk.d.mts must not reference Node Buffer type')
  assert.ok(!codeOnly.includes('RuntimeBridge'), 'internal RuntimeBridge must be stripped')
  assert.ok(!codeOnly.includes('protocol.mjs'), 'public sdk.d.mts must not import protocol.mjs')
  assert.ok(!codeOnly.includes('normalizeComponent'), 'internal normalizeComponent must be stripped')
  assert.ok(!codeOnly.includes('_create'), 'internal Context._create must be stripped')
})

test('BlobWriter and BlobReader support chunking, slicing, early abort/close, and asyncDispose', async () => {
  const chunksWritten: Uint8Array[] = []
  const calls: string[] = []
  let readCursor = 0
  const remoteBytes = new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7, 8, 9])

  const streamingRuntime = {
    nextHandleId: () => 1,
    nextRpcId: () => '1',
    nextContextId: () => 2,
    currentCaller: () => undefined,
    registerCallback: () => 1,
    maxFrameBytes: () => 2048,
    async callRaw(op: string, params: Record<string, unknown>) {
      calls.push(op)
      if (op === 'blob_read') {
        const ref = params.reference as { $blob: number }
        if (ref.$blob === 1) {
          return {
            header: { value: { found: true, len: remoteBytes.byteLength, complete: false, read_id: 77 } },
            binary: remoteBytes.subarray(0, 6),
          }
        }
        return { header: { value: { found: false } }, binary: new Uint8Array(0) }
      }
      if (op === 'blob_read_chunk') {
        const offset = Number(params.offset)
        const maxLen = Number(params.max_len)
        const slice = remoteBytes.subarray(offset, offset + maxLen)
        readCursor = offset + slice.byteLength
        return {
          header: { value: { complete: readCursor >= remoteBytes.byteLength } },
          binary: slice,
        }
      }
      return { header: { value: undefined }, binary: new Uint8Array(0) }
    },
    async call(op: string, _params: Record<string, unknown>, _ctxId: number, binary?: Uint8Array) {
      calls.push(op)
      if (op === 'blob_write_begin') return { upload_id: 55 }
      if (op === 'blob_write_chunk') {
        if (binary) chunksWritten.push(binary.slice())
        return undefined
      }
      if (op === 'blob_write_finish') return { $blob: 1, len: 3000 }
      return undefined
    },
    async callOptimistic() {
      return undefined
    },
    async disposeHandle() {
      return true
    },
    async disposeFiber() {
      return true
    },
    async updateFiber() {},
    async setFiberInject() {},
    async fiberState() {
      return 'active'
    },
  }

  const ctx = makeTestContext(streamingRuntime as unknown as MockRuntime)
  const writer = await ctx.openBlobWriter({ totalLen: 3000 })
  await writer.write(new Uint8Array(0))
  await writer.write(new Uint8Array(2500).fill(7))
  await writer.write(new Uint8Array(500).fill(8))
  assert.equal(writer.bytesWritten, 3000)
  assert.equal(chunksWritten.length, 4)
  const ref = await writer.finish()
  assert.deepEqual(ref, { $blob: 1, len: 3000 })
  await assert.rejects(() => writer.write(new Uint8Array([1])), /already finished/)
  await assert.rejects(() => writer.finish(), /already finished/)

  const abortedWriter = await ctx.openBlobWriter()
  await abortedWriter.abort()
  await assert.rejects(() => abortedWriter.write(new Uint8Array([1])), /aborted/)

  const asyncDisposeSym = (Symbol as { readonly asyncDispose?: symbol }).asyncDispose
  if (typeof asyncDisposeSym === 'symbol') {
    const disposableWriter = await ctx.openBlobWriter()
    const dispose = (disposableWriter as unknown as Record<symbol, () => Promise<void>>)[asyncDisposeSym]
    assert.ok(dispose)
    await dispose.call(disposableWriter)
    await assert.rejects(() => disposableWriter.write(new Uint8Array([1])), /aborted/)
  }

  // BlobReader.read(maxLen) slices initialChunk instead of ignoring maxLen.
  const reader = await ctx.openBlobReader({ $blob: 1, len: remoteBytes.byteLength })
  assert.ok(reader)
  assert.deepEqual(await reader.read(2), new Uint8Array([0, 1]))
  assert.deepEqual(await reader.read(3), new Uint8Array([2, 3, 4]))
  assert.deepEqual(await reader.read(10), new Uint8Array([5]))
  assert.deepEqual(await reader.read(2), new Uint8Array([6, 7]))
  assert.deepEqual(await reader.read(10), new Uint8Array([8, 9]))
  assert.equal(await reader.read(), undefined)
  assert.equal(reader.bytesRead, 10)

  const earlyReader = await ctx.openBlobReader({ $blob: 1, len: remoteBytes.byteLength })
  assert.ok(earlyReader)
  await earlyReader.close()
  assert.ok(calls.includes('blob_read_abort'))
  assert.equal(await earlyReader.read(), undefined)
})

function pauseReply() {
  let enter!: () => void
  let release!: () => void
  let fail!: (error: Error) => void
  const started = new Promise<void>(resolve => {
    enter = resolve
  })
  const gate = new Promise<void>((resolve, reject) => {
    release = resolve
    fail = reject
  })
  const wait = () => {
    enter()
    return gate
  }
  return { wait, started, release, fail }
}

async function pausedBlobWriter(blockAt: number | 'finish' = 1) {
  const runtime = Object.assign(new MockRuntime(), { maxFrameBytes: () => 2048 })
  const { wait, ...gate } = pauseReply()
  const host = {
    staging: true,
    chunks: [] as Uint8Array[],
    finishes: 0,
    aborts: 0,
    blob: new Uint8Array(0),
  }
  runtime.call = async (op, params, _ctxId, binary) => {
    if (op === 'blob_write_begin') return { upload_id: 55 }
    assert.equal(params.upload_id, 55)
    if (op === 'blob_write_abort') {
      host.aborts++
      host.staging = false
      return
    }
    assert.ok(host.staging, 'upload already retired')
    if (op === 'blob_write_chunk') {
      assert.ok(binary && binary.byteLength <= 1024)
      host.chunks.push(binary.slice())
      if (host.chunks.length === blockAt) await wait()
      return
    }
    assert.equal(op, 'blob_write_finish')
    host.finishes++
    if (blockAt === 'finish') await wait()
    host.staging = false
    host.blob = new Uint8Array(Buffer.concat(host.chunks))
    return { $blob: 1, len: host.blob.length }
  }
  const writer = await makeTestContext(runtime).openBlobWriter()
  return { writer, host, ...gate }
}

test('BlobWriter appends complete writes in call order across chunk boundaries', async () => {
  const { writer, host, started, release } = await pausedBlobWriter()
  const a = new Uint8Array(2300).fill(1)
  const b = new Uint8Array(1500).fill(2)
  const writes = Promise.all([writer.write(a), writer.write(b)])
  await started
  assert.equal(host.chunks.length, 1)
  assert.equal(writer.bytesWritten, 0)
  release()
  await writes
  const ref = await writer.finish()
  assert.deepEqual(host.chunks.map(chunk => chunk[0]), [1, 1, 1, 2, 2])
  assert.deepEqual(host.blob, new Uint8Array([...a, ...b]))
  assert.equal(ref.len, a.length + b.length)
  assert.equal(writer.bytesWritten, ref.len)
})

test('BlobWriter.finish waits for accepted writes and rejects later submissions', async () => {
  const { writer, host, started, release } = await pausedBlobWriter()
  const writes = Promise.allSettled([writer.write(new Uint8Array(2049)), writer.write(Uint8Array.of(3))])
  const finished = writer.finish()
  await started
  assert.equal(host.finishes, 0)
  await assert.rejects(writer.write(Uint8Array.of(4)), /already finished/)
  await assert.rejects(writer.finish(), /already finished/)
  release()
  const ref = await finished
  assert.deepEqual((await writes).map(w => w.status), ['fulfilled', 'fulfilled'])
  assert.equal(ref.len, 2050)
  assert.equal(host.blob.at(-1), 3)
  assert.equal(writer.bytesWritten, ref.len)
  await writer.abort()
  assert.equal(host.finishes, 1)
  assert.equal(host.aborts, 0)
})

test('BlobWriter.abort cancels active and queued writes and a waiting finish before the chunk reply', async () => {
  const { writer, host, started, release } = await pausedBlobWriter(2)
  const write = writer.write(new Uint8Array(2500))
  await started
  assert.equal(writer.bytesWritten, 1024)
  const pending = [write, writer.write(Uint8Array.of(3)), writer.finish()]
  const stopped = Promise.all(pending.map(op => assert.rejects(op, /aborted/)))
  await Promise.all([writer.abort(), writer.abort()])
  await stopped
  release()
  await assert.rejects(writer.finish(), /aborted/)
  assert.equal(writer.bytesWritten, 1024)
  assert.equal(host.chunks.length, 2)
  assert.equal(host.finishes, 0)
  assert.equal(host.aborts, 1)
  assert.equal(host.staging, false)
})

test('BlobWriter propagates a failed chunk instead of publishing a partial blob', async () => {
  const { writer, host, started, fail } = await pausedBlobWriter(2)
  const error = new Error('chunk unavailable')
  const pending = [writer.write(new Uint8Array(2500)), writer.write(Uint8Array.of(3)), writer.finish()]
  const rejected = Promise.all(pending.map(op => assert.rejects(op, err => err === error)))
  await started
  fail(error)
  await rejected
  assert.equal(writer.bytesWritten, 1024)
  assert.equal(host.chunks.length, 2)
  assert.equal(host.finishes, 0)
  assert.equal(host.aborts, 1)
  assert.equal(host.staging, false)
})

test('BlobWriter releases staging when finish fails before consuming the upload', async () => {
  const error = new Error('finish unavailable')
  const { writer, host, started, fail } = await pausedBlobWriter('finish')
  await writer.write(Uint8Array.of(1, 2))
  const finished = writer.finish()
  await started
  fail(error)
  await assert.rejects(finished, err => err === error)
  assert.equal(host.staging, false)
  await writer.abort()
  assert.equal(host.aborts, 1)
  await assert.rejects(writer.write(Uint8Array.of(3)), /aborted/)
})

test('BlobWriter.abort does not revoke a submitted finish', async () => {
  const { writer, host, started, release } = await pausedBlobWriter('finish')
  await writer.write(Uint8Array.of(5))
  const finished = writer.finish()
  await started
  await writer.abort()
  release()
  assert.deepEqual(await finished, { $blob: 1, len: 1 })
  assert.equal(host.aborts, 0)
})

async function pausedBlobReader() {
  const runtime = new MockRuntime()
  const data = Uint8Array.of(0, 1, 2, 3, 4, 5, 6, 7, 8)
  const offsets: number[] = []
  const aborts: number[] = []
  const reads = new Set([77])
  const { wait, ...gate } = pauseReply()
  runtime.callRaw = async (op, params) => {
    if (op === 'blob_read') {
      return {
        header: { value: { found: true, len: data.length, complete: false, read_id: 77 } },
        binary: data.subarray(0, 2),
      }
    }
    assert.equal(op, 'blob_read_chunk')
    const id = Number(params.read_id)
    assert.ok(reads.has(id))
    const offset = Number(params.offset)
    offsets.push(offset)
    const binary = data.subarray(offset, offset + Number(params.max_len))
    const complete = offset + binary.length === data.length
    if (complete) reads.delete(id)
    if (offsets.length === 1) await wait()
    return { header: { value: { complete } }, binary }
  }
  runtime.call = async (op, params) => {
    assert.equal(op, 'blob_read_abort')
    const id = Number(params.read_id)
    aborts.push(id)
    reads.delete(id)
  }
  const reader = await makeTestContext(runtime).openBlobReader({ $blob: 1, len: data.length })
  assert.ok(reader)
  assert.deepEqual(await reader.read(), data.subarray(0, 2))
  return { reader, ...gate, offsets, aborts, reads }
}

test('BlobReader assigns successive chunks to concurrent reads in call order', async () => {
  const { reader, started, release, offsets, aborts, reads } = await pausedBlobReader()
  const pair = Promise.all([reader.read(2), reader.read(3)])
  await started
  assert.deepEqual(offsets, [2])
  assert.equal(reader.bytesRead, 2)
  release()
  const chunks = await pair
  assert.deepEqual(offsets, [2, 4])
  assert.deepEqual(chunks, [Uint8Array.of(2, 3), Uint8Array.of(4, 5, 6)])
  assert.equal(reader.bytesRead, 7)
  assert.deepEqual(await Promise.all([reader.read(3), reader.read(3)]), [Uint8Array.of(7, 8), undefined])
  assert.deepEqual(offsets, [2, 4, 7])
  assert.equal(reader.bytesRead, reader.totalLength)
  await reader.close()
  assert.deepEqual(aborts, [])
  assert.equal(reads.size, 0)
})

test('BlobReader.close ends active and queued reads before the host replies', async () => {
  const { reader, started, release, offsets, aborts, reads } = await pausedBlobReader()
  const pending = Promise.all([reader.read(2), reader.read(3)])
  await started
  await reader.close()
  assert.deepEqual(await pending, [undefined, undefined])
  assert.equal(reads.size, 0)
  release()
  await reader.close()
  assert.equal(await reader.read(), undefined)
  assert.equal(reader.bytesRead, 2)
  assert.deepEqual(offsets, [2])
  assert.deepEqual(aborts, [77])
})

test('BlobReader retries the same offset on the next queued read after a failed request', async () => {
  const { reader, started, fail, offsets, aborts, reads } = await pausedBlobReader()
  const first = reader.read(2)
  const second = reader.read(3)
  await started
  fail(new Error('chunk unavailable'))
  await assert.rejects(first, /chunk unavailable/)
  assert.deepEqual(await second, Uint8Array.of(2, 3, 4))
  assert.deepEqual(offsets, [2, 2])
  assert.equal(reader.bytesRead, 5)
  await reader.close()
  assert.deepEqual(aborts, [77])
  assert.equal(reads.size, 0)
})
