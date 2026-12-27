// @yacordis/sdk — Cordis-style component SDK for out-of-process yacordis plugins.

import type { WireFrame } from './protocol.mjs'

export type InjectMap = Record<string, boolean | null | undefined | Record<string, unknown>>

export interface InjectSpec {
  required?: readonly string[]
  optional?: readonly string[]
}

export type InjectDeclaration = readonly string[] | InjectSpec | InjectMap

export interface NormalizedInject {
  required: string[]
  optional: string[]
}

export interface StandardSchemaIssue {
  message: string
  path?: ReadonlyArray<PropertyKey | { key: PropertyKey }>
}

export interface StandardSchemaV1<Output = unknown> {
  readonly '~standard': {
    readonly version: 1
    readonly vendor: string
    validate(value: unknown):
      | { value: Output; issues?: undefined }
      | { issues: ReadonlyArray<StandardSchemaIssue> }
      | Promise<
        | { value: Output; issues?: undefined }
        | { issues: ReadonlyArray<StandardSchemaIssue> }
      >
  }
}

export type ConfigSchema<T = unknown> =
  | StandardSchemaV1<T>
  | ((config: unknown) => T | Promise<T>)

export interface BlobRef {
  $blob: number
  len: number
}

export interface EventOptions {
  prepend?: boolean
}

export interface MiddlewareOptions {
  prepend?: boolean
  scope?: 'global' | 'fiber'
}

export type MiddlewareHandler<Value = any, Ret = Value> = (
  value: Value,
  next: (nextValue?: Value) => Promise<Value>,
  caller?: Context,
) => Ret | Promise<Ret>

export type Disposer = () => void | Promise<void>

export interface AsyncDisposable<T = () => Promise<boolean>> extends PromiseLike<T> {
  (): Promise<boolean>
  then: PromiseLike<T>['then']
  catch<TResult = never>(
    onrejected?: ((reason: unknown) => TResult | PromiseLike<TResult>) | null,
  ): Promise<T | TResult>
  finally(onfinally?: (() => void) | null): Promise<T>
}

export type FiberState =
  | 'pending'
  | 'validating'
  | 'loading'
  | 'active'
  | 'updating'
  | 'unloading'
  | 'failed'
  | 'disposed'

export interface ResolvedFiberHandle {
  (): Promise<boolean>
  dispose(): Promise<boolean>
  update(config: unknown): Promise<void>
  setInject(deps: InjectDeclaration): Promise<void>
  state(): Promise<FiberState>
}

export interface FiberHandle extends ResolvedFiberHandle, PromiseLike<ResolvedFiberHandle> {
  then: PromiseLike<ResolvedFiberHandle>['then']
  catch<TResult = never>(
    onrejected?: ((reason: unknown) => TResult | PromiseLike<TResult>) | null,
  ): Promise<ResolvedFiberHandle | TResult>
  finally(onfinally?: (() => void) | null): Promise<ResolvedFiberHandle>
}

export interface ContextFiber {
  readonly signal: AbortSignal
  middleware<Value = any, Ret = Value>(
    name: string,
    handler: MiddlewareHandler<Value, Ret>,
    options?: Omit<MiddlewareOptions, 'scope'>,
  ): AsyncDisposable
  onUpdate<Config = any, Ret = Config>(
    handler: MiddlewareHandler<Config, Ret>,
    options?: Omit<MiddlewareOptions, 'scope'>,
  ): AsyncDisposable
  setInject(deps: InjectDeclaration): Promise<void>
}

export interface JsonSchema {
  type?: 'any' | 'boolean' | 'string' | 'number' | 'integer' | 'array' | 'object'
  enum?: unknown[]
  minLength?: number
  maxLength?: number
  minimum?: number
  maximum?: number
  items?: JsonSchema
  minItems?: number
  maxItems?: number
  properties?: Record<string, JsonSchema>
  required?: string[]
  default?: unknown
  additionalProperties?: boolean
}

export interface RpcServiceOptions {
  metadata?: Record<string, unknown>
  event?: string
}

export interface RpcMethodContext {
  readonly ctx: Context
  readonly caller?: Context
  readonly signal: AbortSignal
}

export type RpcMethods = Record<string, (this: RpcMethodContext, ...args: any[]) => any>

export type RpcProxy<T = Record<string, (...args: any[]) => Promise<any>>> = {
  [K in keyof T]: T[K] extends (...args: infer A) => infer R ? (...args: A) => Promise<Awaited<R>>
    : (...args: any[]) => Promise<any>
}

export type LogLevel = 'debug' | 'info' | 'warn' | 'error' | number

export type EventListener<Args = any, Ret = any> = (
  args: Args,
  caller?: Context,
) => Ret | Promise<Ret>

export type EffectSetup = () =>
  | void
  | Disposer
  | Disposer[]
  | Promise<void | Disposer | Disposer[]>

export interface ComponentBase<Config = any> {
  name?: string
  inject?: InjectDeclaration
  provides?: readonly string[]
  Config?: ConfigSchema<Config>
}

export interface ComponentObject<Config = any> extends ComponentBase<Config> {
  apply(ctx: Context, config: Config): any
}

export interface ComponentFunction<Config = any> extends ComponentBase<Config> {
  (ctx: Context, config: Config): any
}

export interface ComponentConstructor<Config = any> extends ComponentBase<Config> {
  new(ctx: Context, config: Config): any
}

export type Component<Config = any> =
  | ComponentObject<Config>
  | ComponentFunction<Config>
  | ComponentConstructor<Config>

export interface ComponentManifest {
  name?: string
  inject: NormalizedInject
  provides: string[]
}

export interface NormalizedComponent {
  manifest: ComponentManifest
  configSchema: ConfigSchema | undefined
  apply: (ctx: Context, config: unknown) => unknown
}

export interface RuntimeBridge {
  nextHandleId(): number
  nextRpcId(): number
  nextContextId(): number
  currentCaller(): Context | undefined
  registerCallback(entry: unknown): number
  inheritContextSignal(newCtxId: number, parentCtxId: number): void
  callRaw(op: string, params: Record<string, unknown>, ctxId: number, binary?: Buffer): Promise<WireFrame>
  call(op: string, params: Record<string, unknown>, ctxId: number, binary?: Buffer): Promise<unknown>
  callOptimistic(op: string, params: Record<string, unknown>, ctxId: number): Promise<unknown>
  disposeHandle(handleId: number): Promise<boolean>
  disposeFiber(handleId: number): Promise<boolean>
  updateFiber(handleId: number, config: unknown): Promise<void>
  setFiberInject(handleId: number, deps: InjectDeclaration): Promise<void>
  fiberState(handleId: number): Promise<FiberState>
}

export const logLevel = Object.freeze(
  {
    DEBUG: 0,
    INFO: 1,
    WARN: 2,
    ERROR: 3,
  } as const,
)

const LOG_LEVEL_NAMES: Record<string, number> = {
  debug: logLevel.DEBUG,
  info: logLevel.INFO,
  warn: logLevel.WARN,
  error: logLevel.ERROR,
}

export function defineComponent<C extends ComponentObject>(component: C): C {
  return component
}

export const Component: { readonly define: typeof defineComponent } = Object.freeze({
  define: defineComponent,
})

const SERVICE_INIT: unique symbol = Symbol.for('yacordis.service.init')

export const Service: { readonly init: typeof SERVICE_INIT } = Object.freeze({
  init: SERVICE_INIT,
})

export function normalizeInject(inject?: InjectDeclaration | null): NormalizedInject {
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
    const spec = inject as Record<string, unknown>
    if (Array.isArray(spec.required) || Array.isArray(spec.optional)) {
      return {
        required: Array.isArray(spec.required) ? spec.required.map(String) : [],
        optional: Array.isArray(spec.optional) ? spec.optional.map(String) : [],
      }
    }
    const required: string[] = []
    const optional: string[] = []
    for (const [key, value] of Object.entries(spec)) {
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

function isClassConstructor(fn: unknown): fn is new(ctx: Context, config: unknown) => Record<PropertyKey, unknown> {
  if (typeof fn !== 'function') return false
  const source = Function.prototype.toString.call(fn)
  return /^\s*class\b/.test(source)
}

function normalizeProvides(provides: unknown): string[] {
  if (provides == null) return []
  if (!Array.isArray(provides)) {
    throw new TypeError('provides must be an array of service names')
  }
  return provides.map((item) => String(item))
}

export function normalizeComponent(input: unknown): NormalizedComponent {
  let target: unknown = input
  if (
    input
    && typeof input === 'object'
    && 'default' in input
    && (input as { default?: unknown }).default != null
    && typeof (input as { apply?: unknown }).apply !== 'function'
  ) {
    target = (input as { default: unknown }).default
  }

  let applyFn: (ctx: Context, config: unknown) => unknown
  if (typeof target === 'function') {
    if (isClassConstructor(target)) {
      const Ctor = target
      applyFn = async (ctx: Context, config: unknown) => {
        const instance = new Ctor(ctx, config)
        const initHook = instance?.[Service.init]
        if (typeof initHook === 'function') {
          return await (initHook as () => unknown).call(instance)
        }
        return undefined
      }
    } else {
      const fn = target as (ctx: Context, config: unknown) => unknown
      applyFn = (ctx: Context, config: unknown) => fn(ctx, config)
    }
  } else if (target && typeof target === 'object' && typeof (target as { apply?: unknown }).apply === 'function') {
    const obj = target as { apply: (ctx: Context, config: unknown) => unknown }
    applyFn = (ctx: Context, config: unknown) => obj.apply(ctx, config)
  } else {
    throw new TypeError(
      'component must be a function, a class, an object with apply(), or a module exporting apply()',
    )
  }

  const meta = target as Record<string, unknown>
  const name = typeof meta.name === 'string' && meta.name.length > 0
    ? meta.name
    : undefined
  const inject = normalizeInject(meta.inject as InjectDeclaration | null | undefined)
  const provides = normalizeProvides(meta.provides)
  const configSchema = meta.Config as ConfigSchema | undefined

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

export async function validateConfig(schema: unknown, config: unknown): Promise<unknown> {
  if (schema == null) {
    return config
  }
  if (
    typeof schema === 'object'
    && '~standard' in schema
    && (schema as StandardSchemaV1)['~standard']
    && typeof (schema as StandardSchemaV1)['~standard'].validate === 'function'
  ) {
    const result = await (schema as StandardSchemaV1)['~standard'].validate(config)
    if (result && Array.isArray(result.issues) && result.issues.length > 0) {
      const detail = result.issues
        .map((issue) => {
          const path = Array.isArray(issue.path)
            ? issue.path
              .map((seg: PropertyKey | { key: PropertyKey }) =>
                typeof seg === 'object' && seg !== null ? String(seg.key) : String(seg)
              )
              .join('.')
            : ''
          return path ? `at \`${path}\`: ${issue.message}` : issue.message
        })
        .join('; ')
      throw new Error(`config validation failed: ${detail}`)
    }
    return (result as { value: unknown }).value
  }
  if (typeof schema === 'function') {
    return await (schema as (value: unknown) => unknown)(config)
  }
  return config
}

function attachNoopCatch<T>(promise: Promise<T>): Promise<T> {
  promise.catch(() => {})
  return promise
}

function makeAsyncDisposable(
  ackPromise: Promise<unknown>,
  disposeFn: () => Promise<boolean>,
): AsyncDisposable<() => Promise<boolean>> {
  // Resolved value must not be thenable, otherwise `ackPromise.then(() => fn)`
  // triggers infinite Promise/A+ recursive unwrapping on `await`.
  const dispose = () => disposeFn()
  const fn = (() => disposeFn()) as AsyncDisposable<() => Promise<boolean>>
  const settled = attachNoopCatch(ackPromise.then(() => dispose))
  // oxlint-disable-next-line unicorn/no-thenable -- intentional thenable AsyncDisposable contract
  fn.then = (onFulfilled, onRejected) => settled.then(onFulfilled, onRejected)
  fn.catch = (onRejected) => settled.catch(onRejected)
  fn.finally = (onFinally) => settled.finally(onFinally)
  return fn
}

interface FiberHandleOps {
  dispose: () => Promise<boolean>
  update: (config: unknown) => Promise<void>
  setInject: (deps: InjectDeclaration) => Promise<void>
  state: () => Promise<FiberState>
}

function makeFiberHandle(ackPromise: Promise<unknown>, ops: FiberHandleOps): FiberHandle {
  const dispose = () => ops.dispose()
  const resolved = (() => dispose()) as ResolvedFiberHandle
  resolved.dispose = dispose
  resolved.update = (config) => ops.update(config)
  resolved.setInject = (deps) => ops.setInject(deps)
  resolved.state = () => ops.state()

  const handle = (() => dispose()) as FiberHandle
  const settled = attachNoopCatch(ackPromise.then(() => resolved))
  handle.dispose = dispose
  handle.update = resolved.update
  handle.setInject = resolved.setInject
  handle.state = resolved.state
  // oxlint-disable-next-line unicorn/no-thenable -- intentional thenable FiberHandle contract
  handle.then = (onFulfilled, onRejected) => settled.then(onFulfilled, onRejected)
  handle.catch = (onRejected) => settled.catch(onRejected)
  handle.finally = (onFinally) => settled.finally(onFinally)
  return handle
}

interface RpcMeta {
  $rpc?: {
    event?: unknown
    methods?: unknown
  }
}

interface RpcReply {
  ok?: boolean
  error?: string
  value?: unknown
}

interface GetResult {
  found?: boolean
  value?: unknown
}

interface BailResult {
  bailed?: boolean
  value?: unknown
}

export class Context {
  #runtime: RuntimeBridge
  #ctxId: number
  #fiber: ContextFiber

  constructor(runtime: RuntimeBridge, ctxId: number, fiber: ContextFiber) {
    this.#runtime = runtime
    this.#ctxId = ctxId
    this.#fiber = fiber
  }

  get fiber(): ContextFiber {
    return this.#fiber
  }

  get caller(): Context | undefined {
    return this.#runtime.currentCaller()
  }

  #optimistic(
    op: string,
    params: Record<string, unknown>,
    disposeFn?: () => Promise<boolean>,
  ): AsyncDisposable {
    const promise = this.#runtime.callOptimistic(op, params, this.#ctxId)
    return makeAsyncDisposable(promise, disposeFn ?? (() => Promise.resolve(false)))
  }

  provide(name: string, value: unknown): AsyncDisposable {
    return this.#optimistic('provide', { name: String(name), value: value ?? null })
  }

  set(name: string, value: unknown): AsyncDisposable {
    return this.#optimistic('set', { name: String(name), value: value ?? null })
  }

  intercept(name: string, patch: unknown): AsyncDisposable {
    return this.#optimistic('intercept', { name: String(name), value: patch ?? null })
  }

  provideSchema(name: string, schema: JsonSchema): AsyncDisposable {
    return this.#optimistic('provide_schema', { name: String(name), schema })
  }

  provideService(
    name: string,
    methods: RpcMethods,
    options: RpcServiceOptions = {},
  ): AsyncDisposable {
    if (!methods || typeof methods !== 'object') {
      throw new TypeError('provideService methods must be an object')
    }
    const serviceName = String(name)
    const eventName = typeof options.event === 'string' && options.event.length > 0
      ? options.event
      : `rpc/${serviceName}#${this.#runtime.nextRpcId()}`
    const methodNames = Object.keys(methods).filter((key) => typeof methods[key] === 'function')
    const off = this.on(eventName, async (call: { method?: unknown; args?: unknown }, caller) => {
      if (!call || typeof call.method !== 'string') {
        return { ok: false, error: `invalid RPC call for service "${serviceName}"` }
      }
      const fn = methods[call.method]
      if (typeof fn !== 'function') {
        return { ok: false, error: `unknown method "${call.method}" on service "${serviceName}"` }
      }
      const args = Array.isArray(call.args) ? call.args : []
      try {
        const value: unknown = await fn.apply(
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

  service<T = Record<string, (...args: any[]) => Promise<any>>>(name: string): RpcProxy<T> {
    const serviceName = String(name)
    return new Proxy(Object.create(null) as RpcProxy<T>, {
      get: (_target, prop) => {
        if (
          typeof prop !== 'string'
          || prop === 'then'
          || prop === 'catch'
          || prop === 'finally'
          || prop === 'toJSON'
        ) {
          return undefined
        }
        return async (...args: unknown[]) => {
          const meta = await this.get<RpcMeta>(serviceName)
          if (!meta || !meta.$rpc || typeof meta.$rpc.event !== 'string') {
            throw new Error(`service "${serviceName}" is not available or does not expose RPC`)
          }
          const reply = await this.serial<RpcReply>(meta.$rpc.event, { method: prop, args })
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

  async get<T = unknown>(name: string): Promise<T | undefined> {
    const result = await this.#runtime.call('get', { name: String(name) }, this.#ctxId) as GetResult | undefined
    return result && result.found ? (result.value as T) : undefined
  }

  async has(name: string): Promise<boolean> {
    return Boolean(await this.#runtime.call('has', { name: String(name) }, this.#ctxId))
  }

  on<Args = any, Ret = any>(
    name: string,
    listener: EventListener<Args, Ret>,
    options: EventOptions = {},
  ): AsyncDisposable {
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

  once<Args = any, Ret = any>(
    name: string,
    listener: EventListener<Args, Ret>,
  ): AsyncDisposable {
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

  emit(name: string, args: unknown = null): AsyncDisposable {
    return this.#optimistic('emit', { name: String(name), args: args ?? null })
  }

  async bail<T = unknown>(name: string, args: unknown = null): Promise<T | undefined> {
    const result = await this.#runtime.call(
      'bail',
      { name: String(name), args: args ?? null },
      this.#ctxId,
    ) as BailResult | undefined
    return result && result.bailed ? (result.value as T) : undefined
  }

  async serial<T = unknown>(name: string, args: unknown = null): Promise<T | undefined> {
    const result = await this.#runtime.call(
      'serial',
      { name: String(name), args: args ?? null },
      this.#ctxId,
    ) as BailResult | undefined
    return result && result.bailed ? (result.value as T) : undefined
  }

  async parallel(name: string, args: unknown = null): Promise<void> {
    await this.#runtime.call(
      'parallel',
      { name: String(name), args: args ?? null },
      this.#ctxId,
    )
  }

  async callRpc<T = unknown>(service: string, method: string, args: unknown = null): Promise<T> {
    return await this.#runtime.call(
      'call_rpc',
      { service: String(service), method: String(method), args: args ?? null },
      this.#ctxId,
    ) as T
  }

  middleware<Value = any, Ret = Value>(
    name: string,
    handler: MiddlewareHandler<Value, Ret>,
    options: MiddlewareOptions = {},
  ): AsyncDisposable {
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

  async waterfall<Value = any>(name: string, init: Value | null = null): Promise<Value> {
    return await this.#runtime.call(
      'waterfall',
      { scope: 'global', name: String(name), init: init ?? null },
      this.#ctxId,
    ) as Value
  }

  effect(setup: EffectSetup): AsyncDisposable
  effect(label: string, setup: EffectSetup): AsyncDisposable
  effect(labelOrSetup: string | EffectSetup, maybeSetup?: EffectSetup): AsyncDisposable {
    let label = 'effect'
    let setup: unknown = labelOrSetup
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

  use<Config = any>(component: Component<Config>, config: Config | null = null): FiberHandle {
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

  component<Config = any>(component: Component<Config>, config: Config | null = null): FiberHandle {
    return this.use(component, config)
  }

  inject(deps: InjectDeclaration, callback: (ctx: Context) => unknown): FiberHandle {
    if (typeof callback !== 'function') {
      throw new TypeError('inject callback must be a function')
    }
    return this.use({
      inject: deps,
      apply: (ctx) => callback(ctx),
    })
  }

  isolate(name: string): Context {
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

  log(level: LogLevel, message: string, target = 'yacordis/node'): AsyncDisposable {
    const numeric = typeof level === 'number'
      ? level
      : (LOG_LEVEL_NAMES[String(level).toLowerCase()] ?? logLevel.INFO)
    return this.#optimistic('log', {
      level: numeric,
      target: String(target),
      message: String(message),
    })
  }

  async writeBlob(bytes: Uint8Array | ArrayBuffer | Buffer): Promise<BlobRef> {
    let buf: Buffer
    if (Buffer.isBuffer(bytes)) {
      buf = bytes
    } else if (bytes instanceof Uint8Array) {
      buf = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)
    } else if (bytes instanceof ArrayBuffer) {
      buf = Buffer.from(bytes)
    } else {
      throw new TypeError('writeBlob expects a Uint8Array, Buffer, or ArrayBuffer')
    }
    return await this.#runtime.call('blob_write', {}, this.#ctxId, buf) as BlobRef
  }

  async readBlob(reference: BlobRef): Promise<Uint8Array | undefined> {
    const { header, binary } = await this.#runtime.callRaw(
      'blob_read',
      { reference },
      this.#ctxId,
    )
    const value = header?.value as GetResult | undefined
    if (!value || !value.found) {
      return undefined
    }
    return new Uint8Array(binary.buffer, binary.byteOffset, binary.byteLength)
  }

  async releaseBlob(handle: number): Promise<boolean> {
    return Boolean(await this.#runtime.call('blob_release', { handle: Number(handle) }, this.#ctxId))
  }
}
