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
