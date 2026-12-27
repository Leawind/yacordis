// @yacordis/sdk — Cordis-style component SDK for out-of-process yacordis plugins.

export const logLevel = Object.freeze({
  DEBUG: 0,
  INFO: 1,
  WARN: 2,
  ERROR: 3,
})

const LOG_LEVEL_NAMES = {
  debug: logLevel.DEBUG,
  info: logLevel.INFO,
  warn: logLevel.WARN,
  error: logLevel.ERROR,
}

export function defineComponent(component) {
  return component
}

export const Component = Object.freeze({
  define: defineComponent,
})

export const Service = Object.freeze({
  init: Symbol.for('yacordis.service.init'),
})

export function normalizeInject(inject) {
  if (inject == null) {
    return { required: [], optional: [] }
  }
  if (Array.isArray(inject)) {
    return {
      required: inject.map((item) => String(item)),
      optional: [],
    }
  }
  if (typeof inject === 'object') {
    if (Array.isArray(inject.required) || Array.isArray(inject.optional)) {
      return {
        required: Array.isArray(inject.required) ? inject.required.map(String) : [],
        optional: Array.isArray(inject.optional) ? inject.optional.map(String) : [],
      }
    }
    const required = []
    const optional = []
    for (const [key, value] of Object.entries(inject)) {
      if (value === false) {
        optional.push(key)
      } else {
        required.push(key)
      }
    }
    return { required, optional }
  }
  throw new TypeError('inject must be an array or object')
}

function isClassConstructor(fn) {
  if (typeof fn !== 'function') return false
  const source = Function.prototype.toString.call(fn)
  return /^\s*class\b/.test(source)
}

function normalizeProvides(provides) {
  if (provides == null) return []
  if (!Array.isArray(provides)) {
    throw new TypeError('provides must be an array of service names')
  }
  return provides.map((item) => String(item))
}

export function normalizeComponent(input) {
  let target = input
  if (
    input &&
    typeof input === 'object' &&
    'default' in input &&
    input.default != null &&
    typeof input.apply !== 'function'
  ) {
    target = input.default
  }

  let applyFn
  if (typeof target === 'function') {
    if (isClassConstructor(target)) {
      applyFn = async (ctx, config) => {
        const instance = new target(ctx, config)
        if (instance && typeof instance[Service.init] === 'function') {
          return await instance[Service.init]()
        }
        return undefined
      }
    } else {
      applyFn = (ctx, config) => target(ctx, config)
    }
  } else if (target && typeof target === 'object' && typeof target.apply === 'function') {
    applyFn = (ctx, config) => target.apply(ctx, config)
  } else {
    throw new TypeError(
      'component must be a function, a class, an object with apply(), or a module exporting apply()',
    )
  }

  const name = typeof target.name === 'string' && target.name.length > 0
    ? target.name
    : undefined
  const inject = normalizeInject(target.inject)
  const provides = normalizeProvides(target.provides)
  const configSchema = target.Config

  return {
    manifest: {
      ...(name !== undefined ? { name } : {}),
      inject,
      provides,
    },
    configSchema,
    apply: applyFn,
  }
}

export async function validateConfig(schema, config) {
  if (schema == null) {
    return config
  }
  if (typeof schema === 'object' && schema['~standard'] && typeof schema['~standard'].validate === 'function') {
    const result = await schema['~standard'].validate(config)
    if (result && Array.isArray(result.issues) && result.issues.length > 0) {
      const detail = result.issues
        .map((issue) => {
          const path = Array.isArray(issue.path)
            ? issue.path.map((seg) => (typeof seg === 'object' && seg !== null ? String(seg.key) : String(seg))).join('.')
            : ''
          return path ? `at \`${path}\`: ${issue.message}` : issue.message
        })
        .join('; ')
      throw new Error(`config validation failed: ${detail}`)
    }
    return result.value
  }
  if (typeof schema === 'function') {
    return await schema(config)
  }
  return config
}

function attachNoopCatch(promise) {
  promise.catch(() => {})
  return promise
}

function makeAsyncDisposable(ackPromise, disposeFn) {
  const fn = () => disposeFn()
  const settled = attachNoopCatch(ackPromise.then(() => fn))
  fn.then = (onFulfilled, onRejected) => settled.then(onFulfilled, onRejected)
  fn.catch = (onRejected) => settled.catch(onRejected)
  fn.finally = (onFinally) => settled.finally(onFinally)
  return fn
}

function makeFiberHandle(ackPromise, ops) {
  const dispose = () => ops.dispose()
  const handle = () => dispose()
  const settled = attachNoopCatch(ackPromise.then(() => handle))
  handle.dispose = dispose
  handle.update = (config) => ops.update(config)
  handle.setInject = (deps) => ops.setInject(deps)
  handle.state = () => ops.state()
  handle.then = (onFulfilled, onRejected) => settled.then(onFulfilled, onRejected)
  handle.catch = (onRejected) => settled.catch(onRejected)
  handle.finally = (onFinally) => settled.finally(onFinally)
  return handle
}

export class Context {
  #runtime
  #ctxId
  #fiber

  constructor(runtime, ctxId, fiber) {
    this.#runtime = runtime
    this.#ctxId = ctxId
    this.#fiber = fiber
  }

  get fiber() {
    return this.#fiber
  }

  get caller() {
    return this.#runtime.currentCaller()
  }

  #optimistic(op, params, disposeFn) {
    const promise = this.#runtime.callOptimistic(op, params, this.#ctxId)
    return makeAsyncDisposable(promise, disposeFn ?? (() => Promise.resolve(false)))
  }

  provide(name, value) {
    return this.#optimistic('provide', { name: String(name), value: value ?? null })
  }

  set(name, value) {
    return this.#optimistic('set', { name: String(name), value: value ?? null })
  }

  intercept(name, patch) {
    return this.#optimistic('intercept', { name: String(name), value: patch ?? null })
  }

  provideSchema(name, schema) {
    return this.#optimistic('provide_schema', { name: String(name), schema })
  }

  provideService(name, methods, options = {}) {
    if (!methods || typeof methods !== 'object') {
      throw new TypeError('provideService methods must be an object')
    }
    const serviceName = String(name)
    const eventName = typeof options.event === 'string' && options.event.length > 0
      ? options.event
      : `rpc/${serviceName}#${this.#runtime.nextRpcId()}`
    const methodNames = Object.keys(methods).filter((key) => typeof methods[key] === 'function')
    const off = this.on(eventName, async (call, caller) => {
      if (!call || typeof call.method !== 'string') {
        return { ok: false, error: `invalid RPC call for service "${serviceName}"` }
      }
      const fn = methods[call.method]
      if (typeof fn !== 'function') {
        return { ok: false, error: `unknown method "${call.method}" on service "${serviceName}"` }
      }
      const args = Array.isArray(call.args) ? call.args : []
      try {
        const value = await fn.apply(
          { ctx: this, caller, signal: this.#fiber.signal },
          args,
        )
        return { ok: true, value: value === undefined ? null : value }
      } catch (err) {
        return { ok: false, error: err instanceof Error ? err.message : String(err) }
      }
    })
    const provided = this.provide(serviceName, {
      ...(options.metadata && typeof options.metadata === 'object' ? options.metadata : {}),
      $rpc: { event: eventName, methods: methodNames },
    })
    const ready = Promise.all([off, provided])
    return makeAsyncDisposable(ready, () => off())
  }

  service(name) {
    const serviceName = String(name)
    const ctx = this
    return new Proxy(Object.create(null), {
      get(_target, prop) {
        if (
          typeof prop !== 'string' ||
          prop === 'then' ||
          prop === 'catch' ||
          prop === 'finally' ||
          prop === 'toJSON'
        ) {
          return undefined
        }
        return async (...args) => {
          const meta = await ctx.get(serviceName)
          if (!meta || !meta.$rpc || typeof meta.$rpc.event !== 'string') {
            throw new Error(`service "${serviceName}" is not available or does not expose RPC`)
          }
          const reply = await ctx.bail(meta.$rpc.event, { method: prop, args })
          if (!reply || typeof reply !== 'object') {
            throw new Error(`service "${serviceName}" did not respond to "${prop}"`)
          }
          if (!reply.ok) {
            throw new Error(reply.error || `RPC call "${serviceName}.${prop}" failed`)
          }
          return reply.value
        }
      },
    })
  }

  async get(name) {
    const result = await this.#runtime.call('get', { name: String(name) }, this.#ctxId)
    return result && result.found ? result.value : undefined
  }

  async has(name) {
    return Boolean(await this.#runtime.call('has', { name: String(name) }, this.#ctxId))
  }

  on(name, listener, options = {}) {
    if (typeof listener !== 'function') {
      throw new TypeError('listener must be a function')
    }
    const callbackId = this.#runtime.registerCallback(listener)
    const handleId = this.#runtime.nextHandleId()
    const promise = this.#runtime.callOptimistic(
      'on',
      {
        name: String(name),
        callback_id: callbackId,
        handle_id: handleId,
        prepend: Boolean(options && options.prepend),
      },
      this.#ctxId,
    )
    return makeAsyncDisposable(promise, () => this.#runtime.disposeHandle(handleId))
  }

  once(name, listener) {
    if (typeof listener !== 'function') {
      throw new TypeError('listener must be a function')
    }
    const callbackId = this.#runtime.registerCallback(listener)
    const handleId = this.#runtime.nextHandleId()
    const promise = this.#runtime.callOptimistic(
      'once',
      {
        name: String(name),
        callback_id: callbackId,
        handle_id: handleId,
      },
      this.#ctxId,
    )
    return makeAsyncDisposable(promise, () => this.#runtime.disposeHandle(handleId))
  }

  emit(name, args = null) {
    return this.#optimistic('emit', { name: String(name), args: args ?? null })
  }

  async bail(name, args = null) {
    const result = await this.#runtime.call('bail', { name: String(name), args: args ?? null }, this.#ctxId)
    return result && result.bailed ? result.value : undefined
  }

  middleware(name, handler, options = {}) {
    if (typeof handler !== 'function') {
      throw new TypeError('middleware handler must be a function')
    }
    const callbackId = this.#runtime.registerCallback(handler)
    const handleId = this.#runtime.nextHandleId()
    const promise = this.#runtime.callOptimistic(
      'middleware',
      {
        scope: options && options.scope === 'fiber' ? 'fiber' : 'global',
        name: String(name),
        callback_id: callbackId,
        handle_id: handleId,
        prepend: Boolean(options && options.prepend),
      },
      this.#ctxId,
    )
    return makeAsyncDisposable(promise, () => this.#runtime.disposeHandle(handleId))
  }

  async waterfall(name, init = null) {
    return await this.#runtime.call(
      'waterfall',
      { scope: 'global', name: String(name), init: init ?? null },
      this.#ctxId,
    )
  }

  effect(labelOrSetup, maybeSetup) {
    let label = 'effect'
    let setup = labelOrSetup
    if (typeof labelOrSetup === 'string') {
      label = labelOrSetup
      setup = maybeSetup
    }
    if (typeof setup !== 'function') {
      throw new TypeError('effect setup must be a function')
    }
    const callbackId = this.#runtime.registerCallback(setup)
    const handleId = this.#runtime.nextHandleId()
    const promise = this.#runtime.callOptimistic(
      'effect',
      {
        label,
        callback_id: callbackId,
        handle_id: handleId,
      },
      this.#ctxId,
    )
    return makeAsyncDisposable(promise, () => this.#runtime.disposeHandle(handleId))
  }

  use(component, config = null) {
    const normalized = normalizeComponent(component)
    const callbackId = this.#runtime.registerCallback({
      apply: normalized.apply,
      configSchema: normalized.configSchema,
    })
    const handleId = this.#runtime.nextHandleId()
    const promise = this.#runtime.callOptimistic(
      'component',
      {
        manifest: normalized.manifest,
        callback_id: callbackId,
        handle_id: handleId,
        config: config ?? null,
      },
      this.#ctxId,
    )
    return makeFiberHandle(promise, {
      dispose: () => this.#runtime.disposeFiber(handleId),
      update: (nextConfig) => this.#runtime.updateFiber(handleId, nextConfig ?? null),
      setInject: (deps) => this.#runtime.setFiberInject(handleId, deps),
      state: () => this.#runtime.fiberState(handleId),
    })
  }

  component(component, config = null) {
    return this.use(component, config)
  }

  inject(deps, callback) {
    if (typeof callback !== 'function') {
      throw new TypeError('inject callback must be a function')
    }
    return this.use({
      inject: deps,
      apply: (ctx) => callback(ctx),
    })
  }

  isolate(name) {
    const newCtxId = this.#runtime.nextContextId()
    this.#runtime.inheritContextSignal(newCtxId, this.#ctxId)
    this.#runtime.callOptimistic(
      'isolate',
      {
        name: String(name),
        new_ctx_id: newCtxId,
      },
      this.#ctxId,
    )
    return new Context(this.#runtime, newCtxId, this.#fiber)
  }

  log(level, message, target = 'yacordis/node') {
    const numeric = typeof level === 'number'
      ? level
      : (LOG_LEVEL_NAMES[String(level).toLowerCase()] ?? logLevel.INFO)
    return this.#optimistic('log', {
      level: numeric,
      target: String(target),
      message: String(message),
    })
  }

  async writeBlob(bytes) {
    let buf
    if (Buffer.isBuffer(bytes)) {
      buf = bytes
    } else if (bytes instanceof Uint8Array) {
      buf = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    } else if (bytes instanceof ArrayBuffer) {
      buf = Buffer.from(bytes)
    } else {
      throw new TypeError('writeBlob expects a Uint8Array, Buffer, or ArrayBuffer')
    }
    return await this.#runtime.call('blob_write', {}, this.#ctxId, buf)
  }

  async readBlob(reference) {
    const { header, binary } = await this.#runtime.callRaw(
      'blob_read',
      { reference },
      this.#ctxId,
    )
    if (!header || !header.value || !header.value.found) {
      return undefined
    }
    return new Uint8Array(binary.buffer, binary.byteOffset, binary.byteLength)
  }

  async releaseBlob(handle) {
    return Boolean(await this.#runtime.call('blob_release', { handle: Number(handle) }, this.#ctxId))
  }
}
