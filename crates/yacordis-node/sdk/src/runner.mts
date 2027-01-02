#!/usr/bin/env node
// Subprocess bootstrapper for out-of-process yacordis Node.js components.

import { AsyncLocalStorage } from 'node:async_hooks'
import module from 'node:module'
import path from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

import {
  connectEndpoint,
  FrameReader,
  MAX_FRAME_BYTES,
  PROTOCOL_VERSION,
  type WireFrame,
  type WireHeader,
  writeFrame,
} from './protocol.mjs'
import {
  Context,
  type ContextFiber,
  type FiberState,
  type InjectDeclaration,
  type MiddlewareHandler,
  type MiddlewareOptions,
  normalizeComponent,
  type NormalizedComponent,
  normalizeInject,
  validateConfig,
} from './sdk.mjs'

const SDK_SPECIFIER = '@yacordis/sdk'
const SELF_DIR = path.dirname(fileURLToPath(import.meta.url))
const SDK_URL = pathToFileURL(path.join(SELF_DIR, 'sdk.mjs')).href

// Allow plugins without local node_modules to `import ... from '@yacordis/sdk'`.
if (typeof module.registerHooks === 'function') {
  module.registerHooks({
    resolve(specifier, context, nextResolve) {
      if (specifier === SDK_SPECIFIER) {
        return { url: SDK_URL, shortCircuit: true }
      }
      return nextResolve(specifier, context)
    },
  })
}

interface PendingReply {
  frameId: number
  resolve: (frame: WireFrame) => void
  reject: (err: Error) => void
}

interface InvokeStore {
  frameId: number
  controller: AbortController
  pendingOps: Promise<unknown>[]
  callerCtx: Context | undefined
}

interface WelcomeMessage extends WireHeader {
  type: 'welcome'
  protocol: number
  max_frame_bytes?: number
}

interface HostReplyMessage extends WireHeader {
  type: 'host_reply'
  req_id: number
  ok: boolean
  error?: string
  value?: unknown
}

interface InvokeMessage extends WireHeader {
  type: 'invoke'
  frame_id: number
  kind: 'apply' | 'effect' | 'listener' | 'middleware' | 'disposer'
  callback_id: number
  ctx_id: number
  caller_ctx_id?: number
  args: unknown
}

interface CancelMessage extends WireHeader {
  type: 'cancel'
  frame_id?: number
  ctx_id?: number
}

interface DropCallbackMessage extends WireHeader {
  type: 'drop_callback'
  callback_id: number
}

interface LoadModuleMessage extends WireHeader {
  type: 'load_module'
  req_id: number
  entry: string
}

interface ShutdownMessage extends WireHeader {
  type: 'shutdown'
}

type IncomingMessage =
  | HostReplyMessage
  | InvokeMessage
  | CancelMessage
  | DropCallbackMessage
  | LoadModuleMessage
  | ShutdownMessage
  | WireHeader

interface RegisteredComponent {
  apply: (ctx: Context, config: unknown) => unknown
  configSchema: unknown
}

// Distinguish cleanup that the host has yet to invoke from ordinary callbacks
// that can simply be forgotten when their registration is released.
class ReturnedDisposer {
  readonly run: () => unknown
  constructor(run: () => unknown) {
    this.run = run
  }
}

async function flushPending(pendingOps: Promise<unknown>[]): Promise<void> {
  let firstError: unknown = null
  while (pendingOps.length > 0) {
    const batch = pendingOps.splice(0, pendingOps.length)
    const results = await Promise.allSettled(batch)
    for (const item of results) {
      if (item.status === 'rejected' && firstError === null) {
        firstError = item.reason
      }
    }
  }
  if (firstError !== null) {
    throw firstError
  }
}

function formatError(err: unknown): string {
  if (err instanceof Error) {
    return err.message || String(err)
  }
  return String(err)
}

class GuestRuntime {
  #socket: Parameters<typeof writeFrame>[0] & { end: (cb?: () => void) => void }
  #als = new AsyncLocalStorage<InvokeStore>()
  #nextReqId = 1
  #nextHandleId = 1
  #nextCallbackId = 1
  #nextRpcId = 1
  // Guest mints even context ids (2, 4, 6, ...); host mints odd (1, 3, 5, ...).
  #nextCtxId = 2
  #pendingReplies = new Map<number, PendingReply>()
  #callbacks = new Map<number, unknown>()
  #frames = new Map<number, InvokeStore>()
  #ctxControllers = new Map<number, AbortController>()
  #rootComponent: NormalizedComponent
  #maxFrameBytes: number = MAX_FRAME_BYTES
  #loadSeq = 0
  #shuttingDown = false

  constructor(
    socket: Parameters<typeof writeFrame>[0] & { end: (cb?: () => void) => void },
    rootComponent: NormalizedComponent,
  ) {
    this.#socket = socket
    this.#rootComponent = rootComponent
  }

  maxFrameBytes(): number {
    return this.#maxFrameBytes
  }

  setMaxFrameBytes(maxBytes: number): void {
    if (Number.isInteger(maxBytes) && maxBytes > 0) {
      this.#maxFrameBytes = maxBytes
    }
  }

  nextHandleId(): number {
    return this.#nextHandleId++
  }

  nextRpcId(): string {
    // The event bus spans guest processes, including independent providers
    // installed under the same service name in different isolation groups.
    return `${process.pid}/${this.#nextRpcId++}`
  }

  currentCaller(): Context | undefined {
    return this.#als.getStore()?.callerCtx
  }

  #endFrame(frameId: number, cancelled = false): void {
    const store = this.#frames.get(frameId)
    if (!store) return
    this.#frames.delete(frameId)
    // Timers spawned inside the callback inherit its AsyncLocalStorage store.
    // They must not retain a stale caller, frame ID or completed operations.
    store.frameId = 0
    store.callerCtx = undefined
    store.pendingOps.length = 0
    if (cancelled) store.controller.abort()
  }

  nextContextId(): number {
    const id = this.#nextCtxId
    this.#nextCtxId += 2
    return id
  }

  registerCallback(entry: unknown): number {
    const id = this.#nextCallbackId++
    this.#callbacks.set(id, entry)
    return id
  }

  #makeContext(ctxId: number, signal: AbortSignal): Context {
    const fiber: ContextFiber = Object.freeze({
      signal,
      middleware: <Value = unknown, Ret = Value>(
        name: string,
        handler: MiddlewareHandler<Value, Ret>,
        options: Omit<MiddlewareOptions, 'scope'> = {},
      ) => {
        const ctx = Context._create(this, ctxId, fiber)
        return ctx.middleware(name, handler, { ...options, scope: 'fiber' })
      },
      onUpdate: <Config = unknown, Ret = Config>(
        handler: MiddlewareHandler<Config, Ret>,
        options: Omit<MiddlewareOptions, 'scope'> = {},
      ) => {
        const ctx = Context._create(this, ctxId, fiber)
        return ctx.middleware('update', handler, { ...options, scope: 'fiber' })
      },
      setInject: (deps: InjectDeclaration) => {
        return this.setContextInject(ctxId, deps)
      },
    })
    return Context._create(this, ctxId, fiber)
  }

  callRaw(
    op: string,
    params: Record<string, unknown>,
    ctxId: number,
    binary?: Uint8Array,
  ): Promise<WireFrame> {
    if (this.#shuttingDown) {
      return Promise.reject(new Error('component host is shutting down'))
    }
    const store = this.#als.getStore()
    if (store?.controller.signal.aborted) {
      return Promise.reject(new Error('component invocation cancelled'))
    }
    const frameId = store ? store.frameId : 0
    const reqId = this.#nextReqId++
    return new Promise((resolve, reject) => {
      this.#pendingReplies.set(reqId, { frameId, resolve, reject })
      try {
        writeFrame(
          this.#socket,
          {
            type: 'host_call',
            req_id: reqId,
            frame_id: frameId,
            ctx_id: ctxId,
            op,
            params,
          },
          binary,
        )
      } catch (err) {
        this.#pendingReplies.delete(reqId)
        reject(err instanceof Error ? err : new Error(String(err)))
      }
    })
  }

  async call(
    op: string,
    params: Record<string, unknown>,
    ctxId: number,
    binary?: Uint8Array,
  ): Promise<unknown> {
    const { header } = await this.callRaw(op, params, ctxId, binary)
    return header ? header.value : undefined
  }

  callOptimistic(op: string, params: Record<string, unknown>, ctxId: number): Promise<unknown> {
    const promise = this.call(op, params, ctxId)
    // A rejected operation may fail before the host constructs a callback
    // handle, so its usual drop_callback notification is not guaranteed.
    const callbackId = params.callback_id ?? params.rpc_callback_id
    promise.catch(() => {
      if (typeof callbackId === 'number') this.#callbacks.delete(callbackId)
    })
    const store = this.#als.getStore()
    if (store?.frameId) {
      store.pendingOps.push(promise)
    }
    return promise
  }

  async disposeHandle(handleId: number): Promise<boolean> {
    return Boolean(await this.call('dispose_handle', { handle_id: handleId }, 0))
  }

  async disposeFiber(handleId: number): Promise<boolean> {
    return Boolean(await this.call('fiber_dispose', { handle_id: handleId }, 0))
  }

  async updateFiber(handleId: number, config: unknown): Promise<void> {
    await this.call('fiber_update', { handle_id: handleId, config }, 0)
  }

  async setFiberInject(handleId: number, deps: InjectDeclaration): Promise<void> {
    await this.call('fiber_set_inject', { handle_id: handleId, inject: normalizeInject(deps) }, 0)
  }

  async setContextInject(ctxId: number, deps: InjectDeclaration): Promise<void> {
    await this.call('fiber_set_inject', { inject: normalizeInject(deps) }, ctxId)
  }

  async fiberState(handleId: number): Promise<FiberState> {
    const state = await this.call('fiber_state', { handle_id: handleId }, 0)
    return (state as FiberState | undefined) ?? 'disposed'
  }

  handleMessage(header: IncomingMessage, binary: Buffer): void {
    switch (header.type) {
      case 'host_reply': {
        const msg = header as HostReplyMessage
        const pending = this.#pendingReplies.get(msg.req_id)
        if (!pending) return
        this.#pendingReplies.delete(msg.req_id)
        if (msg.ok) {
          pending.resolve({ header: msg, binary })
        } else {
          pending.reject(new Error(msg.error || 'host call failed'))
        }
        break
      }
      case 'invoke': {
        void this.#handleInvoke(header as InvokeMessage)
        break
      }
      case 'cancel': {
        const msg = header as CancelMessage
        if (msg.frame_id) {
          this.#endFrame(msg.frame_id, true)
          // The host drops nested futures on cancellation. There will be no
          // reply to wake an await in this frame, even if other frames (or
          // background work) are still using the same component context.
          for (const [reqId, pending] of this.#pendingReplies) {
            if (pending.frameId !== msg.frame_id) continue
            this.#pendingReplies.delete(reqId)
            pending.reject(new Error('component invocation cancelled'))
          }
        }
        if (msg.ctx_id !== undefined) {
          // The host cancels an apply by its execution id. Disposers and
          // isolated contexts already hold the same AbortSignal directly.
          this.#ctxControllers.get(msg.ctx_id)?.abort()
          this.#ctxControllers.delete(msg.ctx_id)
        }
        break
      }
      case 'drop_callback': {
        const msg = header as DropCallbackMessage
        if (msg.callback_id !== 0) {
          void this.#dropCallback(msg.callback_id)
        }
        break
      }
      case 'load_module': {
        void this.#handleLoadModule(header as LoadModuleMessage)
        break
      }
      case 'shutdown': {
        this.#shutdown()
        break
      }
      default:
        break
    }
  }

  async #handleInvoke(msg: InvokeMessage): Promise<void> {
    const {
      frame_id: frameId,
      kind,
      callback_id: callbackId,
      ctx_id: ctxId,
      caller_ctx_id: callerCtxId,
      args,
    } = msg
    const frameController = new AbortController()
    const pendingOps: Promise<unknown>[] = []
    // Caller ids are minted for this invocation only, including RPC calls.
    const callerCtx = callerCtxId !== undefined
      ? this.#makeContext(callerCtxId, frameController.signal)
      : undefined
    const store: InvokeStore = {
      frameId,
      controller: frameController,
      pendingOps,
      callerCtx,
    }
    this.#frames.set(frameId, store)

    let disposers: number[] | undefined
    try {
      const outcome = await this.#als.run(store, async () => {
        if (kind === 'apply') {
          // A fresh apply execution starts with an un-aborted controller.
          const controller = new AbortController()
          this.#ctxControllers.set(ctxId, controller)

          const component = (callbackId === 0
            ? this.#rootComponent
            : this.#callbacks.get(callbackId)) as RegisteredComponent | undefined
          if (!component) {
            throw new Error(`unknown component callback id ${callbackId}`)
          }
          const ctx = this.#makeContext(ctxId, controller.signal)
          const resolvedConfig = await validateConfig(component.configSchema, args)
          frameController.signal.throwIfAborted()
          const ret = await component.apply(ctx, resolvedConfig)
          disposers = this.#collectDisposers(ret)
          await flushPending(pendingOps)
          return { ok: true, disposers }
        }

        if (kind === 'effect') {
          const setup = this.#callbacks.get(callbackId)
          if (typeof setup !== 'function') {
            throw new Error(`unknown effect callback id ${callbackId}`)
          }
          const ret: unknown = await setup()
          disposers = this.#collectDisposers(ret)
          await flushPending(pendingOps)
          return { ok: true, disposers }
        }

        if (kind === 'listener') {
          const listener = this.#callbacks.get(callbackId)
          if (typeof listener !== 'function') {
            throw new Error(`unknown listener callback id ${callbackId}`)
          }
          const ret: unknown = await listener(args, callerCtx)
          await flushPending(pendingOps)
          if (ret !== undefined && ret !== null) {
            return { ok: true, bailed: true, value: ret }
          }
          return { ok: true, bailed: false }
        }

        if (kind === 'middleware') {
          const handler = this.#callbacks.get(callbackId)
          if (typeof handler !== 'function') {
            throw new Error(`unknown middleware callback id ${callbackId}`)
          }
          const next = async (...nextArgs: unknown[]) => {
            if (!store.frameId || this.#als.getStore() !== store) {
              throw new Error('middleware next() is only valid in its original invocation')
            }
            const nextValue = nextArgs.length > 0 ? nextArgs[0] : args
            return await this.call('middleware_next', { value: nextValue }, ctxId)
          }
          const ret: unknown = await handler(args, next, callerCtx)
          await flushPending(pendingOps)
          return { ok: true, value: ret === undefined ? null : ret }
        }

        if (kind === 'disposer') {
          const disposer = this.#callbacks.get(callbackId)
          this.#callbacks.delete(callbackId)
          if (disposer instanceof ReturnedDisposer) {
            const run = disposer.run
            await run()
            await flushPending(pendingOps)
          }
          return { ok: true }
        }

        throw new Error(`unknown invoke kind: ${String(kind)}`)
      })

      if (!this.#shuttingDown && !frameController.signal.aborted) {
        writeFrame(this.#socket, {
          type: 'invoke_result',
          frame_id: frameId,
          ...outcome,
        })
        disposers = undefined // The host now owns these callbacks.
      }
    } catch (err) {
      try {
        await flushPending(pendingOps)
      } catch {
        // Prefer the primary callback error.
      }
      if (!this.#shuttingDown && !frameController.signal.aborted) {
        writeFrame(this.#socket, {
          type: 'invoke_result',
          frame_id: frameId,
          ok: false,
          error: formatError(err),
        })
      }
    } finally {
      this.#endFrame(frameId)
      // Setup may have completed after cancellation, or one of the queued
      // registrations may have failed before its result could be published.
      while (disposers?.length) await this.#dropCallback(disposers.pop()!)
    }
  }

  async #handleLoadModule(msg: LoadModuleMessage): Promise<void> {
    try {
      const absoluteEntry = path.resolve(msg.entry)
      const url = `${pathToFileURL(absoluteEntry).href}?yacordis_v=${++this.#loadSeq}`
      const mod: unknown = await import(url)
      const normalized = normalizeComponent(mod)
      const entry: RegisteredComponent = {
        apply: normalized.apply,
        configSchema: normalized.configSchema,
      }
      const callbackId = this.registerCallback(entry)
      if (!this.#shuttingDown) {
        writeFrame(this.#socket, {
          type: 'load_module_reply',
          req_id: msg.req_id,
          ok: true,
          callback_id: callbackId,
          manifest: normalized.manifest,
        })
      }
    } catch (err) {
      if (!this.#shuttingDown) {
        writeFrame(this.#socket, {
          type: 'load_module_reply',
          req_id: msg.req_id,
          ok: false,
          error: formatError(err),
        })
      }
    }
  }

  #dropCallback(id: number): void | Promise<void> {
    const entry = this.#callbacks.get(id)
    this.#callbacks.delete(id)
    if (!(entry instanceof ReturnedDisposer)) return
    // A cancelled frame may no longer call into the host, even when a late
    // reply crossed the cancel message on the wire. Local cleanup still runs.
    const controller = new AbortController()
    controller.abort()
    return this.#als.run({ frameId: 0, controller, pendingOps: [], callerCtx: undefined }, async () => {
      try {
        const run = entry.run
        await run()
      } catch (err) {
        console.warn('Late disposer failed:', formatError(err))
      }
    })
  }

  #collectDisposers(ret: unknown): number[] {
    if (typeof ret === 'function') {
      return [this.registerCallback(new ReturnedDisposer(ret as () => unknown))]
    }
    if (Array.isArray(ret)) {
      const ids: number[] = []
      for (const item of ret) {
        if (typeof item === 'function') {
          ids.push(this.registerCallback(new ReturnedDisposer(item as () => unknown)))
        }
      }
      return ids
    }
    return []
  }

  #shutdown(): void {
    if (this.#shuttingDown) return
    this.#shuttingDown = true
    for (const frameId of this.#frames.keys()) this.#endFrame(frameId, true)
    for (const controller of this.#ctxControllers.values()) {
      controller.abort()
    }
    for (const pending of this.#pendingReplies.values()) {
      pending.reject(new Error('component host is shutting down'))
    }
    this.#pendingReplies.clear()
    try {
      writeFrame(this.#socket, { type: 'bye' })
      this.#socket.end(() => {
        process.exit(0)
      })
      setTimeout(() => process.exit(0), 200).unref()
    } catch {
      process.exit(0)
    }
  }
}

async function main(): Promise<void> {
  const entryPath = process.argv[2]
  const interval = Number(process.argv[3])
  const target = process.argv[4]
  const monitor = target?.startsWith('yacordis/node/memory/')
    && Number.isInteger(interval) && interval >= 100 && interval <= 2_147_483_647
  if (monitor) process.argv.splice(3, 2)
  if (!entryPath) {
    throw new Error('missing component entry path argument')
  }
  const endpoint = process.env.YACORDIS_IPC_ENDPOINT
  const token = process.env.YACORDIS_IPC_TOKEN
  const envProto = Number(process.env.YACORDIS_IPC_PROTOCOL || PROTOCOL_VERSION)
  if (!endpoint || !token) {
    throw new Error('missing YACORDIS_IPC_ENDPOINT or YACORDIS_IPC_TOKEN')
  }
  if (envProto !== PROTOCOL_VERSION) {
    throw new Error(`protocol version mismatch: host=${envProto}, sdk=${PROTOCOL_VERSION}`)
  }

  let rootComponent: NormalizedComponent
  if (entryPath === '--worker') {
    rootComponent = {
      manifest: {
        name: 'yacordis-node-worker',
        inject: { required: [], optional: [] },
        provides: [],
      },
      configSchema: undefined,
      apply: () => undefined,
    }
  } else {
    const absoluteEntry = path.resolve(entryPath)
    const mod: unknown = await import(pathToFileURL(absoluteEntry).href)
    rootComponent = normalizeComponent(mod)
  }

  const socket = await connectEndpoint(endpoint)
  const runtime = new GuestRuntime(socket, rootComponent)
  const reader = new FrameReader()
  let welcomed = false

  const welcomePromise = new Promise<void>((resolve, reject) => {
    const onError = (err: Error) => reject(err)
    const onClose = () => {
      if (!welcomed) {
        reject(new Error('IPC socket closed before welcome'))
      } else {
        process.exit(0)
      }
    }
    socket.on('error', onError)
    socket.on('close', onClose)
    socket.on('data', (chunk: Buffer) => {
      let frames: WireFrame[]
      try {
        frames = reader.push(chunk)
      } catch (err) {
        if (!welcomed) reject(err)
        else {
          console.error(formatError(err))
          process.exit(1)
        }
        return
      }
      for (const frame of frames) {
        if (!welcomed) {
          const msg = frame.header as Partial<WelcomeMessage>
          if (msg.type !== 'welcome') {
            reject(new Error(`expected welcome message, got ${String(msg.type)}`))
            return
          }
          if (msg.protocol !== PROTOCOL_VERSION) {
            reject(new Error(`protocol mismatch in welcome: ${String(msg.protocol)}`))
            return
          }
          if (
            typeof msg.max_frame_bytes === 'number'
            && Number.isInteger(msg.max_frame_bytes)
            && msg.max_frame_bytes > 0
          ) {
            reader.setMaxBytes(msg.max_frame_bytes)
            runtime.setMaxFrameBytes(msg.max_frame_bytes)
          }
          welcomed = true
          resolve()
        } else {
          runtime.handleMessage(frame.header, frame.binary)
        }
      }
    })
  })

  writeFrame(socket, {
    type: 'hello',
    protocol: PROTOCOL_VERSION,
    token,
    manifest: rootComponent.manifest,
  })

  await welcomePromise
  if (monitor) {
    // No component context or pending invocation owns these samples. Schedule
    // the next one only once the host has consumed the previous one.
    const sample = async () => {
      try {
        await runtime.call('log', {
          level: -2_147_483_648,
          target,
          message: JSON.stringify({ pid: process.pid, ...process.memoryUsage() }),
        }, 0)
      } catch {
        return
      }
      setTimeout(sample, interval).unref()
    }
    setTimeout(sample, interval).unref()
  }
}

main().catch((err) => {
  console.error(formatError(err))
  process.exit(1)
})
