#!/usr/bin/env node
// Subprocess bootstrapper for out-of-process yacordis Node.js components.

import { AsyncLocalStorage } from 'node:async_hooks'
import module from 'node:module'
import path from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

import {
  connectEndpoint,
  FrameReader,
  PROTOCOL_VERSION,
  writeFrame,
} from './protocol.mjs'
import { Context, normalizeComponent, normalizeInject, validateConfig } from './sdk.mjs'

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

async function flushPending(pendingOps) {
  let firstError = null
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

function formatError(err) {
  if (err instanceof Error) {
    return err.message || String(err)
  }
  return String(err)
}

class GuestRuntime {
  #socket
  #als = new AsyncLocalStorage()
  #nextReqId = 1
  #nextHandleId = 1
  #nextCallbackId = 1
  #nextRpcId = 1
  // Guest mints even context ids (2, 4, 6, ...); host mints odd (1, 3, 5, ...).
  #nextCtxId = 2
  #pendingReplies = new Map()
  #callbacks = new Map()
  #frameControllers = new Map()
  #ctxControllers = new Map()
  #ctxToRoot = new Map()
  #ownCtxIds = new Set()
  #rootComponent
  #shuttingDown = false

  constructor(socket, rootComponent) {
    this.#socket = socket
    this.#rootComponent = rootComponent
  }

  nextHandleId() {
    return this.#nextHandleId++
  }

  nextRpcId() {
    return this.#nextRpcId++
  }

  currentCaller() {
    const store = this.#als.getStore()
    return store ? store.callerCtx : undefined
  }

  nextContextId() {
    const id = this.#nextCtxId
    this.#nextCtxId += 2
    return id
  }

  registerCallback(entry) {
    const id = this.#nextCallbackId++
    this.#callbacks.set(id, entry)
    return id
  }

  inheritContextSignal(newCtxId, parentCtxId) {
    const rootId = this.#ctxToRoot.get(parentCtxId) ?? parentCtxId
    this.#ctxToRoot.set(newCtxId, rootId)
    this.#ownCtxIds.add(newCtxId)
  }

  #getContextController(ctxId) {
    const rootId = this.#ctxToRoot.get(ctxId) ?? ctxId
    let controller = this.#ctxControllers.get(rootId)
    if (!controller) {
      controller = new AbortController()
      this.#ctxControllers.set(rootId, controller)
    }
    return controller
  }

  #makeContext(ctxId, { isTransient = false } = {}) {
    const controller = this.#getContextController(ctxId)
    const runtime = this
    const fiber = Object.freeze({
      signal: controller.signal,
      middleware(name, handler, options = {}) {
        const ctx = new Context(runtime, ctxId, fiber)
        return ctx.middleware(name, handler, { ...options, scope: 'fiber' })
      },
      onUpdate(handler, options = {}) {
        const ctx = new Context(runtime, ctxId, fiber)
        return ctx.middleware('update', handler, { ...options, scope: 'fiber' })
      },
      setInject(deps) {
        return runtime.setContextInject(ctxId, deps)
      },
    })
    if (!isTransient) {
      this.#ownCtxIds.add(ctxId)
    }
    return new Context(this, ctxId, fiber)
  }

  callRaw(op, params, ctxId, binary) {
    if (this.#shuttingDown) {
      return Promise.reject(new Error('component host is shutting down'))
    }
    const store = this.#als.getStore()
    const frameId = store ? store.frameId : 0
    const reqId = this.#nextReqId++
    return new Promise((resolve, reject) => {
      this.#pendingReplies.set(reqId, { resolve, reject })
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
    })
  }

  async call(op, params, ctxId, binary) {
    const { header } = await this.callRaw(op, params, ctxId, binary)
    return header ? header.value : undefined
  }

  callOptimistic(op, params, ctxId) {
    const promise = this.call(op, params, ctxId)
    promise.catch(() => {})
    const store = this.#als.getStore()
    if (store && Array.isArray(store.pendingOps)) {
      store.pendingOps.push(promise)
    }
    return promise
  }

  async disposeHandle(handleId) {
    return Boolean(await this.call('dispose_handle', { handle_id: handleId }, 0))
  }

  async disposeFiber(handleId) {
    return Boolean(await this.call('fiber_dispose', { handle_id: handleId }, 0))
  }

  async updateFiber(handleId, config) {
    await this.call('fiber_update', { handle_id: handleId, config }, 0)
  }

  async setFiberInject(handleId, deps) {
    await this.call('fiber_set_inject', { handle_id: handleId, inject: normalizeInject(deps) }, 0)
  }

  async setContextInject(ctxId, deps) {
    await this.call('fiber_set_inject', { inject: normalizeInject(deps) }, ctxId)
  }

  async fiberState(handleId) {
    const state = await this.call('fiber_state', { handle_id: handleId }, 0)
    return state ?? 'disposed'
  }

  handleMessage(header, binary) {
    switch (header.type) {
      case 'host_reply': {
        const pending = this.#pendingReplies.get(header.req_id)
        if (!pending) return
        this.#pendingReplies.delete(header.req_id)
        if (header.ok) {
          pending.resolve({ header, binary })
        } else {
          pending.reject(new Error(header.error || 'host call failed'))
        }
        break
      }
      case 'invoke': {
        void this.#handleInvoke(header)
        break
      }
      case 'cancel': {
        if (header.frame_id && this.#frameControllers.has(header.frame_id)) {
          this.#frameControllers.get(header.frame_id).abort()
        }
        if (header.ctx_id !== undefined) {
          const rootId = this.#ctxToRoot.get(header.ctx_id) ?? header.ctx_id
          const controller = this.#ctxControllers.get(rootId)
          if (controller) {
            controller.abort()
          }
        }
        break
      }
      case 'drop_callback': {
        if (header.callback_id !== 0) {
          this.#callbacks.delete(header.callback_id)
        }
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

  async #handleInvoke(msg) {
    const {
      frame_id: frameId,
      kind,
      callback_id: callbackId,
      ctx_id: ctxId,
      caller_ctx_id: callerCtxId,
      args,
    } = msg
    const frameController = new AbortController()
    this.#frameControllers.set(frameId, frameController)
    const pendingOps = []
    const isTransientCaller = callerCtxId !== undefined && callerCtxId !== ctxId && !this.#ownCtxIds.has(callerCtxId)
    const callerCtx = callerCtxId !== undefined
      ? this.#makeContext(callerCtxId, { isTransient: isTransientCaller })
      : undefined
    const store = {
      frameId,
      signal: frameController.signal,
      pendingOps,
      callerCtx,
    }

    try {
      const outcome = await this.#als.run(store, async () => {
        if (kind === 'apply') {
          // A fresh apply execution starts with an un-aborted controller.
          this.#ctxToRoot.set(ctxId, ctxId)
          this.#ctxControllers.set(ctxId, new AbortController())

          const component = callbackId === 0
            ? this.#rootComponent
            : this.#callbacks.get(callbackId)
          if (!component) {
            throw new Error(`unknown component callback id ${callbackId}`)
          }
          const ctx = this.#makeContext(ctxId)
          const resolvedConfig = await validateConfig(component.configSchema, args)
          const ret = await component.apply(ctx, resolvedConfig)
          await flushPending(pendingOps)
          return this.#normalizeApplyReturn(ret)
        }

        if (kind === 'effect') {
          const setup = this.#callbacks.get(callbackId)
          if (typeof setup !== 'function') {
            throw new Error(`unknown effect callback id ${callbackId}`)
          }
          const ret = await setup()
          await flushPending(pendingOps)
          const disposers = this.#collectDisposers(ret)
          return { ok: true, disposers }
        }

        if (kind === 'listener') {
          const listener = this.#callbacks.get(callbackId)
          if (typeof listener !== 'function') {
            throw new Error(`unknown listener callback id ${callbackId}`)
          }
          const ret = await listener(args, callerCtx)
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
          const next = async (...nextArgs) => {
            const nextValue = nextArgs.length > 0 ? nextArgs[0] : args
            return await this.call('middleware_next', { value: nextValue }, ctxId)
          }
          const ret = await handler(args, next, callerCtx)
          await flushPending(pendingOps)
          return { ok: true, value: ret === undefined ? null : ret }
        }

        if (kind === 'disposer') {
          const disposer = this.#callbacks.get(callbackId)
          this.#callbacks.delete(callbackId)
          if (typeof disposer === 'function') {
            await disposer()
            await flushPending(pendingOps)
          }
          return { ok: true }
        }

        throw new Error(`unknown invoke kind: ${kind}`)
      })

      if (!this.#shuttingDown) {
        writeFrame(this.#socket, {
          type: 'invoke_result',
          frame_id: frameId,
          ...outcome,
        })
      }
    } catch (err) {
      try {
        await flushPending(pendingOps)
      } catch {
        // Prefer the primary callback error.
      }
      if (!this.#shuttingDown) {
        writeFrame(this.#socket, {
          type: 'invoke_result',
          frame_id: frameId,
          ok: false,
          error: formatError(err),
        })
      }
    } finally {
      this.#frameControllers.delete(frameId)
      if (isTransientCaller) {
        this.#ctxControllers.delete(callerCtxId)
        this.#ctxToRoot.delete(callerCtxId)
      }
    }
  }

  #normalizeApplyReturn(ret) {
    const disposers = this.#collectDisposers(ret)
    if (disposers.length > 0) {
      return { ok: true, disposers }
    }
    return { ok: true }
  }

  #collectDisposers(ret) {
    if (typeof ret === 'function') {
      return [this.registerCallback(ret)]
    }
    if (Array.isArray(ret)) {
      const ids = []
      for (const item of ret) {
        if (typeof item === 'function') {
          ids.push(this.registerCallback(item))
        }
      }
      return ids
    }
    return []
  }

  #shutdown() {
    if (this.#shuttingDown) return
    this.#shuttingDown = true
    for (const controller of this.#frameControllers.values()) {
      controller.abort()
    }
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

async function main() {
  const entryPath = process.argv[2]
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

  const absoluteEntry = path.resolve(entryPath)
  const mod = await import(pathToFileURL(absoluteEntry).href)
  const rootComponent = normalizeComponent(mod)

  const socket = await connectEndpoint(endpoint)
  const runtime = new GuestRuntime(socket, rootComponent)
  const reader = new FrameReader()
  let welcomed = false

  const welcomePromise = new Promise((resolve, reject) => {
    const onError = (err) => reject(err)
    const onClose = () => {
      if (!welcomed) {
        reject(new Error('IPC socket closed before welcome'))
      } else {
        process.exit(0)
      }
    }
    socket.on('error', onError)
    socket.on('close', onClose)
    socket.on('data', (chunk) => {
      let frames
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
          if (frame.header.type !== 'welcome') {
            reject(new Error(`expected welcome message, got ${frame.header.type}`))
            return
          }
          if (frame.header.protocol !== PROTOCOL_VERSION) {
            reject(new Error(`protocol mismatch in welcome: ${frame.header.protocol}`))
            return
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
}

main().catch((err) => {
  console.error(formatError(err))
  process.exit(1)
})
