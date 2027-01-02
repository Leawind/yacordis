// @yacordis/sdk — Cordis-style component SDK for out-of-process yacordis plugins.

/**
 * Augment this interface via `declare module '@yacordis/sdk'` to enable
 * automatic type inference for `ctx.get`, `ctx.set`,
 * `ctx.intercept`, `ctx.has`, and `ctx.service`.
 *
 * @example
 * ```ts
 * declare module '@yacordis/sdk' {
 *   interface Services {
 *     database: { url: string }
 *     calc: { add(a: number, b: number): number }
 *   }
 * }
 * ```
 */
// oxlint-disable-next-line typescript/no-empty-object-type -- intentional declaration-merging hook
export interface Services {}

/**
 * Augment this interface via `declare module '@yacordis/sdk'` to enable
 * automatic type inference for `ctx.on`, `ctx.once`, `ctx.emit`, `ctx.bail`,
 * `ctx.serial`, and `ctx.parallel`.
 *
 * Each property maps an event name to its handler signature `(args) => ret`.
 *
 * @example
 * ```ts
 * declare module '@yacordis/sdk' {
 *   interface Events {
 *     'user/login': (args: { userId: string }) => void
 *     'math/double': (args: { n: number }) => number
 *   }
 * }
 * ```
 */
// oxlint-disable-next-line typescript/no-empty-object-type -- intentional declaration-merging hook
export interface Events {}

/** Known service name from {@link Services}, or any dynamic string key. */
export type ServiceName = (keyof Services & string) | (string & {})

/** Known event name from {@link Events}, or any dynamic string key. */
export type EventName = (keyof Events & string) | (string & {})

/** Extract the payload type for an augmented event key. */
export type EventArgs<K extends keyof Events> = Events[K] extends (args: infer A, ...rest: any[]) => any ? A
  : unknown

/** Extract the awaited return type for an augmented event key. */
export type EventRet<K extends keyof Events> = Events[K] extends (...args: any[]) => infer R ? Awaited<R>
  : unknown

/**
 * Map form of `inject`: `{ database: true, metrics: false }` where `false`
 * marks an optional dependency and any truthy value marks a required one.
 */
export type InjectMap = Record<string, boolean | null | undefined | Record<string, unknown>>

/** Structured form of `inject` separating required and optional service names. */
export interface InjectSpec {
  /** Services that must be active before the component body runs. */
  required?: readonly ServiceName[]
  /** Services that are read dynamically without gating activation. */
  optional?: readonly ServiceName[]
}

/** Accepted `inject` declaration shapes on a component or `ctx.inject()`. */
export type InjectDeclaration = readonly ServiceName[] | InjectSpec | InjectMap

/** @internal */
export interface NormalizedInject {
  required: string[]
  optional: string[]
}

/** One validation issue reported by a {@link StandardSchemaV1} validator. */
export interface StandardSchemaIssue {
  message: string
  path?: ReadonlyArray<PropertyKey | { key: PropertyKey }>
}

/**
 * Standard Schema v1 interface (implemented by Zod, Valibot, ArkType, etc.).
 * Pass any Standard Schema v1 object as a component's `Config` property for
 * automatic runtime validation and TypeScript config inference.
 */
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

/** Schema accepted by `Component.Config`: a Standard Schema v1 object or validator function. */
export type ConfigSchema<T = unknown> =
  | StandardSchemaV1<T>
  | ((config: unknown) => T | Promise<T>)

/** Reference to a host-owned binary blob (`{"$blob": id, "len": bytes}`). */
export interface BlobRef {
  $blob: number
  len: number
}

/** Binary payload accepted by {@link Context.writeBlob} and {@link BlobWriter.write} (includes Node `Buffer`). */
export type BlobInput = Uint8Array | ArrayBufferView | ArrayBuffer

/** Options for {@link Context.openBlobWriter}. */
export interface BlobWriteOptions {
  /**
   * Optional expected total byte length. When provided, the host pre-allocates
   * the destination buffer and validates the exact final size on {@link BlobWriter.finish}.
   */
  totalLen?: number
}

function toUint8Array(bytes: BlobInput): Uint8Array {
  if (bytes instanceof Uint8Array) {
    return bytes
  }
  if (ArrayBuffer.isView(bytes)) {
    return new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength)
  }
  if (bytes instanceof ArrayBuffer) {
    return new Uint8Array(bytes)
  }
  throw new TypeError('blob input must be a Uint8Array, ArrayBufferView, or ArrayBuffer')
}

/**
 * Streaming writer for publishing large binary payloads into host-owned blob
 * memory without buffering the entire payload in JavaScript heap.
 */
export class BlobWriter {
  #runtime: RuntimeBridge
  #ctxId: number
  #uploadId: number
  #chunkLimit: number
  #written = 0
  #state: 'open' | 'draining' | 'submitted' | 'aborted' = 'open'
  #tail: Promise<void> | undefined
  #cancelChunk: (() => void) | undefined
  #cleanup: Promise<void> | undefined

  /** @internal */
  constructor(runtime: RuntimeBridge, ctxId: number, uploadId: number, chunkLimit: number) {
    this.#runtime = runtime
    this.#ctxId = ctxId
    this.#uploadId = uploadId
    this.#chunkLimit = chunkLimit
  }

  /** Number of bytes acknowledged by the host before completion or abort. */
  get bytesWritten(): number {
    return this.#written
  }

  #checkAborted(): void {
    if (this.#state === 'aborted') {
      throw new Error('BlobWriter has been aborted')
    }
  }

  #checkOpen(): void {
    this.#checkAborted()
    if (this.#state !== 'open') {
      throw new Error('BlobWriter is already finished')
    }
  }

  /**
   * Append bytes in call order, including all chunks of each concurrent write.
   * Keep the input unchanged until the promise settles. A failed chunk aborts
   * the upload and rejects queued writes.
   */
  async write(bytes: BlobInput): Promise<void> {
    this.#checkOpen()
    const current = this.#append(toUint8Array(bytes), this.#tail)
    this.#tail = current
    try {
      await current
    } finally {
      if (this.#tail === current) this.#tail = undefined
    }
  }

  async #append(view: Uint8Array, previous: Promise<void> | undefined): Promise<void> {
    if (previous) await previous
    this.#checkAborted()
    try {
      for (let offset = 0; offset < view.byteLength; offset += this.#chunkLimit) {
        const slice = view.subarray(offset, offset + this.#chunkLimit)
        // A fresh cancellation promise bounds the number of retained reactions
        // to one chunk, even for a long-lived upload.
        const cancelled = new Promise<void>(resolve => {
          this.#cancelChunk = resolve
        })
        await Promise.race([
          this.#runtime.call('blob_write_chunk', { upload_id: this.#uploadId }, this.#ctxId, slice),
          cancelled,
        ])
        this.#checkAborted()
        this.#written += slice.byteLength
      }
    } catch (err) {
      if (this.#state !== 'aborted') await this.abort()
      throw err
    } finally {
      this.#cancelChunk = undefined
    }
  }

  /**
   * Stop accepting writes, wait for earlier writes, then publish the blob.
   * On failure, request staging cleanup and propagate the original error.
   */
  async finish(): Promise<BlobRef> {
    this.#checkOpen()
    this.#state = 'draining'
    if (this.#tail) await this.#tail
    this.#checkAborted()
    this.#state = 'submitted'
    try {
      return await this.#runtime.call(
        'blob_write_finish',
        { upload_id: this.#uploadId },
        this.#ctxId,
      ) as BlobRef
    } catch (err) {
      await this.#discard()
      throw err
    }
  }

  /**
   * Cancel pending writes and release staging. Aborting a waiting finish is
   * possible until the finalization request has been sent to the host.
   */
  abort(): Promise<void> {
    if (this.#state === 'submitted') return Promise.resolve()
    return this.#discard()
  }

  #discard(): Promise<void> {
    if (this.#cleanup) return this.#cleanup
    this.#state = 'aborted'
    this.#cancelChunk?.()
    this.#cleanup = this.#abortUpload()
    return this.#cleanup
  }

  async #abortUpload(): Promise<void> {
    try {
      await this.#runtime.call('blob_write_abort', { upload_id: this.#uploadId }, this.#ctxId)
    } catch {
      // Best-effort cleanup if the IPC link is already closing.
    }
  }
}

/**
 * Streaming reader for consuming a host-owned {@link BlobRef} chunk by chunk
 * without allocating a single contiguous `Uint8Array` for the whole payload.
 */
export class BlobReader implements AsyncIterable<Uint8Array> {
  #runtime: RuntimeBridge
  #ctxId: number
  #totalLen: number
  #readId: number | undefined
  #chunkLimit: number
  #initialChunk: Uint8Array | undefined
  #offset = 0
  #done = false
  #closed = false
  #tail: Promise<void> | undefined
  #cancelRead: (() => void) | undefined

  /** @internal */
  constructor(
    runtime: RuntimeBridge,
    ctxId: number,
    totalLen: number,
    initialChunk: Uint8Array,
    readId: number | undefined,
    complete: boolean,
    chunkLimit: number,
  ) {
    this.#runtime = runtime
    this.#ctxId = ctxId
    this.#totalLen = totalLen
    this.#readId = readId
    this.#chunkLimit = chunkLimit
    this.#initialChunk = initialChunk.byteLength > 0 ? initialChunk : undefined
    this.#done = complete && this.#initialChunk === undefined
  }

  /** Total byte length of the underlying host blob. */
  get totalLength(): number {
    return this.#totalLen
  }

  /** Number of bytes returned to the caller so far. */
  get bytesRead(): number {
    return this.#offset
  }

  /**
   * Read the next chunk of bytes, or `undefined` when EOF is reached or the
   * reader has been closed. Concurrent reads consume bytes in call order.
   */
  async read(maxLen?: number): Promise<Uint8Array | undefined> {
    if (this.#closed || this.#done) {
      return undefined
    }
    if (this.#initialChunk !== undefined) {
      const limit = maxLen !== undefined && Number.isInteger(maxLen) && maxLen > 0
        ? Math.min(maxLen, this.#chunkLimit)
        : this.#initialChunk.byteLength
      let chunk: Uint8Array
      if (limit < this.#initialChunk.byteLength) {
        chunk = this.#initialChunk.subarray(0, limit)
        this.#initialChunk = this.#initialChunk.subarray(limit)
      } else {
        chunk = this.#initialChunk
        this.#initialChunk = undefined
      }
      this.#offset += chunk.byteLength
      if (
        this.#initialChunk === undefined
        && (this.#readId === undefined || this.#offset >= this.#totalLen)
      ) {
        this.#done = true
      }
      return chunk
    }
    if (this.#readId === undefined || this.#offset >= this.#totalLen) {
      this.#done = true
      return undefined
    }
    // Reserve a turn before awaiting. The next offset depends on the actual
    // reply length, and a failed request must leave that offset available.
    const previous = this.#tail
    let finish!: () => void
    const finished = new Promise<void>(resolve => {
      finish = resolve
    })
    this.#tail = finished
    try {
      if (previous) await previous
      if (this.#closed || this.#done) return undefined

      const requested = maxLen !== undefined && Number.isInteger(maxLen) && maxLen > 0
        ? Math.min(maxLen, this.#chunkLimit)
        : this.#chunkLimit
      // close() can end this turn and unblock its successors even if the
      // host never replies to the outstanding chunk request.
      this.#cancelRead = finish
      const next = await Promise.race([
        this.#runtime.callRaw(
          'blob_read_chunk',
          { read_id: this.#readId, offset: this.#offset, max_len: requested },
          this.#ctxId,
        ),
        finished,
      ])
      if (this.#closed || next === undefined) return undefined
      const chunk = new Uint8Array(
        next.binary.buffer,
        next.binary.byteOffset,
        next.binary.byteLength,
      )
      this.#offset += chunk.byteLength
      const meta = next.header?.value as { complete?: boolean } | undefined
      if (meta?.complete || chunk.byteLength === 0 || this.#offset >= this.#totalLen) {
        this.#done = true
      }
      return chunk.byteLength > 0 ? chunk : undefined
    } catch (err) {
      if (this.#closed) return undefined
      throw err
    } finally {
      this.#cancelRead = undefined
      if (this.#tail === finished) this.#tail = undefined
      finish()
    }
  }

  /** End pending reads with `undefined` and release the host-side read state. */
  async close(): Promise<void> {
    if (this.#closed) {
      return
    }
    this.#closed = true
    this.#initialChunk = undefined
    this.#cancelRead?.()
    if (!this.#done && this.#readId !== undefined) {
      const readId = this.#readId
      this.#done = true
      try {
        await this.#runtime.call('blob_read_abort', { read_id: readId }, this.#ctxId)
      } catch {
        // Best-effort cleanup if the IPC link is already closing.
      }
    }
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<Uint8Array, void, undefined> {
    try {
      while (true) {
        const chunk = await this.read()
        if (chunk === undefined) {
          break
        }
        yield chunk
      }
    } finally {
      await this.close()
    }
  }
}

const ASYNC_DISPOSE = (Symbol as { readonly asyncDispose?: symbol }).asyncDispose
if (typeof ASYNC_DISPOSE === 'symbol') {
  Object.defineProperty(BlobWriter.prototype, ASYNC_DISPOSE, {
    value(this: BlobWriter): Promise<void> {
      return this.abort()
    },
    configurable: true,
    writable: true,
  })
  Object.defineProperty(BlobReader.prototype, ASYNC_DISPOSE, {
    value(this: BlobReader): Promise<void> {
      return this.close()
    },
    configurable: true,
    writable: true,
  })
}

/** Options for {@link Context.on}. */
export interface EventOptions {
  /** Register ahead of previously added listeners on the same event. */
  prepend?: boolean
}

/** Options for {@link Context.middleware}. */
export interface MiddlewareOptions {
  /** Register ahead of previously added middleware on the same chain. */
  prepend?: boolean
  /** `'global'` attaches to the shared bus; `'fiber'` scopes to this fiber only. */
  scope?: 'global' | 'fiber'
}

/**
 * Middleware participating in {@link Context.waterfall}. The third argument
 * is the dispatch context. Call `next` at most once during this invocation.
 */
export type MiddlewareHandler<Value = any, Ret = Value> = (
  value: Value,
  next: (nextValue?: Value) => Promise<Value>,
  caller?: Context,
) => Ret | Promise<Ret>

/** Cleanup callback returned from `apply()`, `effect()`, or `[Service.init]()`. */
export type Disposer = () => void | Promise<void>

/**
 * Optimistic handle returned by registration methods (`on`, `effect`, ...).
 *
 * Call directly (`off()`) to dispose, or `await` it to wait until the host
 * acknowledges the registration (resolving to the dispose function).
 */
export interface AsyncDisposable<T = () => Promise<boolean>> extends PromiseLike<T> {
  (): Promise<boolean>
  then: PromiseLike<T>['then']
  catch<TResult = never>(
    onrejected?: ((reason: unknown) => TResult | PromiseLike<TResult>) | null,
  ): Promise<T | TResult>
  finally(onfinally?: (() => void) | null): Promise<T>
}

/** Cordis v4 8-state fiber lifecycle state. */
export type FiberState =
  | 'pending'
  | 'validating'
  | 'loading'
  | 'active'
  | 'updating'
  | 'unloading'
  | 'failed'
  | 'disposed'

/** Resolved handle for an installed child fiber. */
export interface ResolvedFiberHandle {
  /** Shorthand for {@link dispose}. */
  (): Promise<boolean>
  /** Dispose the child fiber and revert all of its effects. */
  dispose(): Promise<boolean>
  /** Push a new config value to the child fiber. */
  update(config: unknown): Promise<void>
  /** Dynamically replace the child fiber's `inject` declarations. */
  setInject(deps: InjectDeclaration): Promise<void>
  /** Query the child fiber's current {@link FiberState}. */
  state(): Promise<FiberState>
}

/**
 * Optimistic handle returned by {@link Context.use}, {@link Context.component},
 * and {@link Context.inject}. Callable to dispose, and awaitable to wait for
 * installation to settle.
 */
export interface FiberHandle extends ResolvedFiberHandle, PromiseLike<ResolvedFiberHandle> {
  then: PromiseLike<ResolvedFiberHandle>['then']
  catch<TResult = never>(
    onrejected?: ((reason: unknown) => TResult | PromiseLike<TResult>) | null,
  ): Promise<ResolvedFiberHandle | TResult>
  finally(onfinally?: (() => void) | null): Promise<ResolvedFiberHandle>
}

/** Controls for the current component execution's owning fiber (`ctx.fiber`). */
export interface ContextFiber {
  /** Aborted as soon as this fiber begins unloading, restarting, or disposing. */
  readonly signal: AbortSignal
  /** Register a fiber-scoped middleware on this fiber's private event emitter. */
  middleware<Value = any, Ret = Value>(
    name: string,
    handler: MiddlewareHandler<Value, Ret>,
    options?: Omit<MiddlewareOptions, 'scope'>,
  ): AsyncDisposable
  /**
   * Intercept accepted config updates on this fiber. Return a value without
   * calling `next()` to apply the update in place without restarting; call
   * `await next(nextConfig)` to delegate to the default restart.
   */
  onUpdate<Config = any, Ret = Config>(
    handler: MiddlewareHandler<Config, Ret>,
    options?: Omit<MiddlewareOptions, 'scope'>,
  ): AsyncDisposable
  /** Dynamically replace this fiber's `inject` declarations at runtime. */
  setInject(deps: InjectDeclaration): Promise<void>
}

/** Declarative JSON schema subset accepted by {@link Context.provideSchema}. */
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

/** Options for {@link Context.setRpc}. */
export interface RpcServiceOptions {
  /** Extra JSON metadata published alongside `$rpc` on the service value. */
  metadata?: Record<string, unknown>
  /** Explicit event name backing RPC dispatch (defaults to an auto-generated name). */
  event?: string
}

/** `this` binding inside methods registered via {@link Context.setRpc}. */
export interface RpcMethodContext {
  /** Provider's own context. */
  readonly ctx: Context
  /** Dispatch context for this call, also available as `this.ctx.caller`. */
  readonly caller?: Context
  /** Provider fiber's cancellation signal. */
  readonly signal: AbortSignal
}

/** Method map accepted by {@link Context.setRpc}. */
export type RpcMethods = Record<string, (this: RpcMethodContext, ...args: any[]) => any>

/**
 * Async RPC client proxy returned by {@link Context.service}.
 * Keeps callable methods from `T` and lifts their return types into `Promise`.
 */
export type RpcProxy<T = Record<string, (...args: any[]) => Promise<any>>> = {
  [K in keyof T as T[K] extends (...args: any[]) => any ? K : never]: T[K] extends (
    ...args: infer A
  ) => infer R ? (...args: A) => Promise<Awaited<R>>
    : never
}

/** Log level accepted by {@link Context.log}. */
export type LogLevel = 'debug' | 'info' | 'warn' | 'error' | number

/**
 * Listener for {@link Context.on} and {@link Context.once}. The second
 * argument is the dispatch context, with the dispatcher's service bindings.
 */
export type EventListener<Args = any, Ret = any> = (
  args: Args,
  caller?: Context,
) => Ret | Promise<Ret>

/** Setup callback passed to {@link Context.effect}. May return disposer(s). */
export type EffectSetup = () =>
  | void
  | Disposer
  | Disposer[]
  | Promise<void | Disposer | Disposer[]>

/** Shared metadata fields accepted by all component shapes. */
export interface ComponentBase<Config = any> {
  /** Human-readable component name used in logs and diagnostics. */
  name?: string
  /** Required and optional service dependencies. */
  inject?: InjectDeclaration
  /** Reserve all names together for the lifetime of the fiber, waiting for any conflicts to clear. */
  provides?: readonly ServiceName[]
  /** Optional schema or validator function that validates/transforms raw config. */
  Config?: ConfigSchema<Config>
}

/** Object component shape (`{ name?, inject?, Config?, apply(ctx, config) }`). */
export interface ComponentObject<Config = any> extends ComponentBase<Config> {
  apply(ctx: Context, config: Config): unknown
}

/** Object component with a `Config` schema whose output types `apply`'s `config`. */
export interface ComponentObjectWithSchema<Config> extends ComponentBase<Config> {
  Config: ConfigSchema<Config>
  apply(ctx: Context, config: NoInfer<Config>): unknown
}

/** Object component without a `Config` schema. */
export interface ComponentObjectWithoutSchema<Config = unknown> extends ComponentBase<Config> {
  Config?: undefined
  apply(ctx: Context, config: Config): unknown
}

/** Function component shape (`(ctx, config) => ...`). */
export interface ComponentFunction<Config = any> extends ComponentBase<Config> {
  (ctx: Context, config: Config): unknown
}

/** Class component shape (`new (ctx, config) => ...`, optionally with `[Service.init]()`). */
export interface ComponentConstructor<Config = any> extends ComponentBase<Config> {
  new(ctx: Context, config: Config): unknown
}

/** Any component form accepted by {@link Context.use} / {@link Context.component}. */
export type Component<Config = any> =
  | ComponentObject<Config>
  | ComponentFunction<Config>
  | ComponentConstructor<Config>

/** @internal */
export interface ComponentManifest {
  name?: string
  inject: NormalizedInject
  provides: string[]
}

/** @internal */
export interface NormalizedComponent {
  manifest: ComponentManifest
  configSchema: ConfigSchema | undefined
  apply: (ctx: Context, config: unknown) => unknown
}

/** @internal */
export interface RawWireFrame {
  header: Record<string, unknown>
  binary: Uint8Array
}

/** @internal */
export interface RuntimeBridge {
  nextHandleId(): number
  nextRpcId(): string
  nextContextId(): number
  currentCaller(): Context | undefined
  registerCallback(entry: unknown): number
  callRaw(op: string, params: Record<string, unknown>, ctxId: number, binary?: Uint8Array): Promise<RawWireFrame>
  call(op: string, params: Record<string, unknown>, ctxId: number, binary?: Uint8Array): Promise<unknown>
  callOptimistic(op: string, params: Record<string, unknown>, ctxId: number): Promise<unknown>
  disposeHandle(handleId: number): Promise<boolean>
  disposeFiber(handleId: number): Promise<boolean>
  updateFiber(handleId: number, config: unknown): Promise<void>
  setFiberInject(handleId: number, deps: InjectDeclaration): Promise<void>
  fiberState(handleId: number): Promise<FiberState>
  maxFrameBytes?(): number
}

const DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024
const DEFAULT_BLOB_CHUNK_BYTES = 4 * 1024 * 1024

function blobChunkLimit(runtime: RuntimeBridge): number {
  const maxFrame = runtime.maxFrameBytes?.() ?? DEFAULT_MAX_FRAME_BYTES
  return Math.min(DEFAULT_BLOB_CHUNK_BYTES, Math.max(1024, Math.floor(maxFrame / 2)))
}

/** Numeric log level constants matching `yacordis-component-api::log_level`. */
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

/**
 * Define a typed object component with automatic inference for `ctx` and
 * `config` (inferred from `Config` when a Standard Schema v1 or validator
 * function is provided).
 *
 * @example
 * ```ts
 * export default defineComponent({
 *   name: 'greeter',
 *   inject: ['database'],
 *   provides: ['greeter'],
 *   Config: (raw) => ({ greeting: String((raw as { greeting?: unknown })?.greeting ?? 'hello') }),
 *   apply(ctx, config) {
 *     ctx.set('greeter', { greeting: config.greeting })
 *   },
 * })
 * ```
 */
export function defineComponent<Config>(
  component: ComponentObjectWithSchema<Config>,
): ComponentObject<Config>
export function defineComponent<Config = unknown>(
  component: ComponentObjectWithoutSchema<Config>,
): ComponentObject<Config>
export function defineComponent<Config = unknown>(
  component: ComponentObject<Config>,
): ComponentObject<Config> {
  return component
}

/** Namespace alias providing {@link defineComponent} as `Component.define(...)`. */
export const Component: { readonly define: typeof defineComponent } = Object.freeze({
  define: defineComponent,
})

const SERVICE_INIT: unique symbol = Symbol.for('yacordis.service.init')

/**
 * Symbol namespace for class components: implement `async [Service.init]()` to
 * run async initialization after construction and optionally return disposers.
 */
export const Service: { readonly init: typeof SERVICE_INIT } = Object.freeze({
  init: SERVICE_INIT,
})

/** @internal */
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
      if (value === false || value === null || value === undefined) {
        optional.push(key)
      } else if (typeof value === 'object' && 'required' in value) {
        const req = (value as { required: unknown }).required
        if (typeof req !== 'boolean') {
          throw new TypeError(`inject entry \`${key}\` has non-boolean \`required\` flag`)
        }
        if (req) {
          required.push(key)
        } else {
          optional.push(key)
        }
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
  if (!Array.isArray(provides) || provides.some((name) => typeof name !== 'string')) {
    throw new TypeError('provides must be an array of service names')
  }
  return [...provides]
}

/** @internal */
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

/** @internal */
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

interface GetResult {
  found?: boolean
  value?: unknown
}

interface BailResult {
  bailed?: boolean
  value?: unknown
}

// A worker runs one SDK instance across its modules and apply executions.
// Symbol.for keys are permanently interned by JS and cannot be weak keys.
const localLabels = new WeakMap<symbol, number>()
const registeredLabels = new Map<symbol, number>()
let nextLabelId = 0

function isolateLabelId(label: symbol): number {
  if (typeof label !== 'symbol') throw new TypeError('isolate label must be a symbol')
  const labels = Symbol.keyFor(label) === undefined ? localLabels : registeredLabels
  const existing = labels.get(label)
  if (existing !== undefined) return existing
  // Never reuse an ID. A derived context can outlive the symbol on the guest.
  if (nextLabelId > 0xffff_ffff) throw new RangeError('isolation labels exhausted')
  const id = nextLabelId++
  labels.set(label, id)
  return id
}

/**
 * Scoped mediator passed to every component body, listener, and middleware.
 *
 * The runtime flushes optimistic writes and registrations before the enclosing
 * callback returns. The owning fiber withdraws service values on disposal and
 * unwinds registered effects in reverse order.
 */
export class Context {
  #runtime: RuntimeBridge
  #ctxId: number
  #fiber: ContextFiber

  private constructor(runtime: RuntimeBridge, ctxId: number, fiber: ContextFiber) {
    this.#runtime = runtime
    this.#ctxId = ctxId
    this.#fiber = fiber
  }

  /** @internal */
  static _create(runtime: RuntimeBridge, ctxId: number, fiber: ContextFiber): Context {
    return new Context(runtime, ctxId, fiber)
  }

  /** Controls and cancellation signal for this context's owning fiber. */
  get fiber(): ContextFiber {
    return this.#fiber
  }

  /**
   * Dispatch context during a listener, middleware or RPC invocation.
   * This follows the current async call, including across `await`. After the
   * callback returns, background tasks see `undefined`. Register effects on
   * the caller to tie their lifetime to its fiber.
   */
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

  /** Publish or update a JSON service declared in this component's `provides`.
   * The host rejects writes outside the owning fiber and isolation group.
   */
  set<K extends keyof Services & string>(name: K, value: Services[K]): Promise<void>
  set(name: string & {}, value: unknown): Promise<void>
  set(name: string, value: unknown): Promise<void> {
    const write = this.#runtime.callOptimistic('set', { name: String(name), value: value ?? null }, this.#ctxId)
    return attachNoopCatch(write.then(() => {}))
  }

  /**
   * Register a view-layer intercept patch for a JSON service (deep-merged
   * along the fiber chain without triggering dependent reloads).
   */
  intercept<K extends keyof Services & string>(name: K, patch: Partial<Services[K]>): AsyncDisposable
  intercept(name: string & {}, patch: unknown): AsyncDisposable
  intercept(name: string, patch: unknown): AsyncDisposable {
    return this.#optimistic('intercept', { name: String(name), value: patch ?? null })
  }

  /** Register a declarative JSON schema gate for a service name (reverted on dispose). */
  provideSchema(name: ServiceName, schema: JsonSchema): AsyncDisposable {
    return this.#optimistic('provide_schema', { name: String(name), schema })
  }

  /**
   * Publish RPC methods for a service declared in `provides`.
   * The host installs the methods and metadata in one write and
   * releases the previous handler when the service is replaced. Callers invoke
   * methods through {@link service}. Each method receives the caller's scoped
   * {@link Context} as `this.caller`.
   */
  setRpc(
    name: ServiceName,
    methods: RpcMethods,
    options: RpcServiceOptions = {},
  ): Promise<void> {
    if (!methods || typeof methods !== 'object') {
      throw new TypeError('setRpc methods must be an object')
    }
    const serviceName = String(name)
    const eventName = typeof options.event === 'string' && options.event.length > 0
      ? options.event
      : `rpc/${serviceName}#${this.#runtime.nextRpcId()}`
    const methodNames = Object.keys(methods).filter((key) => typeof methods[key] === 'function')
    const listener: EventListener<{ method?: unknown; args?: unknown }> = async (call, caller) => {
      if (!call || typeof call.method !== 'string') {
        return { ok: false, error: `invalid RPC call for service "${serviceName}"` }
      }
      const fn = methods[call.method]
      if (typeof fn !== 'function') {
        return { ok: false, error: `unknown method "${call.method}" on service "${serviceName}"` }
      }
      const args = Array.isArray(call.args)
        ? call.args
        : (call.args === undefined || call.args === null ? [] : [call.args])
      try {
        const value: unknown = await fn.apply(
          { ctx: this, caller, signal: this.#fiber.signal },
          args,
        )
        return { ok: true, value: value === undefined ? null : value }
      } catch (err) {
        return { ok: false, error: err instanceof Error ? err.message : String(err) }
      }
    }
    const value = {
      ...(options.metadata && typeof options.metadata === 'object' ? options.metadata : {}),
      $rpc: { event: eventName, methods: methodNames },
    }
    const write = this.#runtime.callOptimistic('set', {
      name: serviceName,
      value,
      rpc_callback_id: this.#runtime.registerCallback(listener),
    }, this.#ctxId)
    return attachNoopCatch(write.then(() => {}))
  }

  /**
   * Create a typed client for a native or {@link setRpc} service. The host
   * selects the current endpoint and interprets the argument list in one call.
   */
  service<K extends keyof Services & string>(name: K): RpcProxy<Services[K]>
  service<T = Record<string, (...args: any[]) => Promise<any>>>(name: string & {}): RpcProxy<T>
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
          || prop === 'toString'
          || prop === 'valueOf'
          || prop === 'constructor'
        ) {
          return undefined
        }
        return (...args: unknown[]) =>
          this.#runtime.call('call_rpc_positional', { service: serviceName, method: prop, args }, this.#ctxId)
      },
    })
  }

  /** Read a JSON service visible from this context, or `undefined` if absent. */
  get<K extends keyof Services & string>(name: K): Promise<Services[K] | undefined>
  get<T = unknown>(name: string & {}): Promise<T | undefined>
  async get<T = unknown>(name: string): Promise<T | undefined> {
    const result = await this.#runtime.call('get', { name: String(name) }, this.#ctxId) as GetResult | undefined
    return result && result.found ? (result.value as T) : undefined
  }

  /** Check whether a service is currently resolvable from this context. */
  async has(name: ServiceName): Promise<boolean> {
    return Boolean(await this.#runtime.call('has', { name: String(name) }, this.#ctxId))
  }

  /**
   * Subscribe to an event. Listeners participate in both sync (`emit`/`bail`)
   * and async (`serial`/`parallel`) dispatches and are removed automatically
   * when the owning fiber disposes.
   */
  on<K extends keyof Events & string>(
    name: K,
    listener: EventListener<EventArgs<K>, EventRet<K> | void>,
    options?: EventOptions,
  ): AsyncDisposable
  on<Args = any, Ret = any>(
    name: string & {},
    listener: EventListener<Args, Ret>,
    options?: EventOptions,
  ): AsyncDisposable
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

  /** Register a one-shot event listener that unsubscribes before its first call. */
  once<K extends keyof Events & string>(
    name: K,
    listener: EventListener<EventArgs<K>, EventRet<K> | void>,
  ): AsyncDisposable
  once<Args = any, Ret = any>(
    name: string & {},
    listener: EventListener<Args, Ret>,
  ): AsyncDisposable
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

  /** Dispatch an event to all listeners in registration order, ignoring return values. */
  emit<K extends keyof Events & string>(name: K, args: EventArgs<K>): AsyncDisposable
  emit(name: string & {}, args?: unknown): AsyncDisposable
  emit(name: string, args: unknown = null): AsyncDisposable {
    return this.#optimistic('emit', { name: String(name), args: args ?? null })
  }

  /**
   * Dispatch an event and return the first non-nullish listener result,
   * short-circuiting the remaining listeners.
   */
  bail<K extends keyof Events & string>(name: K, args: EventArgs<K>): Promise<EventRet<K> | undefined>
  bail<T = unknown>(name: string & {}, args?: unknown): Promise<T | undefined>
  async bail<T = unknown>(name: string, args: unknown = null): Promise<T | undefined> {
    const result = await this.#runtime.call(
      'bail',
      { name: String(name), args: args ?? null },
      this.#ctxId,
    ) as BailResult | undefined
    return result && result.bailed ? (result.value as T) : undefined
  }

  /**
   * Asynchronously dispatch an event sequentially to all listeners (sync and
   * async), short-circuiting on the first non-nullish result (Cordis v4 `serial`).
   */
  serial<K extends keyof Events & string>(name: K, args: EventArgs<K>): Promise<EventRet<K> | undefined>
  serial<T = unknown>(name: string & {}, args?: unknown): Promise<T | undefined>
  async serial<T = unknown>(name: string, args: unknown = null): Promise<T | undefined> {
    const result = await this.#runtime.call(
      'serial',
      { name: String(name), args: args ?? null },
      this.#ctxId,
    ) as BailResult | undefined
    return result && result.bailed ? (result.value as T) : undefined
  }

  /**
   * Asynchronously dispatch an event concurrently to all listeners (sync and
   * async) and wait until every listener has settled (Cordis v4 `parallel`).
   */
  parallel<K extends keyof Events & string>(name: K, args: EventArgs<K>): Promise<void>
  parallel(name: string & {}, args?: unknown): Promise<void>
  async parallel(name: string, args: unknown = null): Promise<void> {
    await this.#runtime.call(
      'parallel',
      { name: String(name), args: args ?? null },
      this.#ctxId,
    )
  }

  /** Invoke a method on an async RPC service registered with `Context::set_rpc` or {@link setRpc}. */
  async callRpc<T = unknown>(service: ServiceName, method: string, args: unknown = null): Promise<T> {
    return await this.#runtime.call(
      'call_rpc',
      { service: String(service), method: String(method), args: args ?? null },
      this.#ctxId,
    ) as T
  }

  /** Register a middleware participating in {@link waterfall}. */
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

  /** Run the middleware chain for `name`, returning the transformed value. */
  async waterfall<Value = any>(name: string, init: Value | null = null): Promise<Value> {
    return await this.#runtime.call(
      'waterfall',
      { scope: 'global', name: String(name), init: init ?? null },
      this.#ctxId,
    ) as Value
  }

  /**
   * Register a revertible effect. Nested registrations inside `setup` are
   * collected into this effect and reverted in reverse order when disposed.
   */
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

  /** Install a child component scoped to this context's fiber. */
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

  /** Alias for {@link use}. */
  component<Config = any>(component: Component<Config>, config: Config | null = null): FiberHandle {
    return this.use(component, config)
  }

  /** Install an inline reactive child component gated by `deps`. */
  inject(deps: InjectDeclaration, callback: (ctx: Context) => unknown): FiberHandle {
    if (typeof callback !== 'function') {
      throw new TypeError('inject callback must be a function')
    }
    return this.use({
      inject: deps,
      apply: (ctx) => callback(ctx),
    })
  }

  /**
   * Derive a context with a fresh isolation group for one service. Pass the
   * same symbol to share that service across branches in this worker.
   */
  isolate(name: ServiceName, label?: symbol): Context {
    const labelId = label === undefined ? undefined : isolateLabelId(label)
    const newCtxId = this.#runtime.nextContextId()
    this.#runtime.callOptimistic(
      'isolate',
      {
        name: String(name),
        new_ctx_id: newCtxId,
        ...(labelId === undefined ? {} : { label_id: labelId }),
      },
      this.#ctxId,
    )
    return new Context(this.#runtime, newCtxId, this.#fiber)
  }

  /** Emit a structured log line to the host logger. */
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

  /**
   * Publish binary data into host-owned blob memory without JSON encoding,
   * returning a {@link BlobRef} that can be embedded in events or RPC payloads.
   * Payloads larger than a single IPC chunk are transparently streamed in chunks.
   */
  async writeBlob(bytes: BlobInput): Promise<BlobRef> {
    const view = toUint8Array(bytes)

    const chunkLimit = blobChunkLimit(this.#runtime)
    if (view.byteLength <= chunkLimit) {
      return await this.#runtime.call('blob_write', {}, this.#ctxId, view) as BlobRef
    }

    const begin = await this.#runtime.call(
      'blob_write_begin',
      { total_len: view.byteLength },
      this.#ctxId,
    ) as { upload_id?: number } | undefined
    const uploadId = begin?.upload_id
    if (typeof uploadId !== 'number') {
      throw new Error('host did not return a valid upload_id for chunked blob_write')
    }
    try {
      for (let offset = 0; offset < view.byteLength; offset += chunkLimit) {
        const end = Math.min(offset + chunkLimit, view.byteLength)
        const slice = view.subarray(offset, end)
        await this.#runtime.call('blob_write_chunk', { upload_id: uploadId }, this.#ctxId, slice)
      }
      return await this.#runtime.call(
        'blob_write_finish',
        { upload_id: uploadId },
        this.#ctxId,
      ) as BlobRef
    } catch (err) {
      void this.#runtime.call('blob_write_abort', { upload_id: uploadId }, this.#ctxId).catch(() => {})
      throw err
    }
  }

  /**
   * Open a streaming {@link BlobWriter} for writing large binary payloads into
   * host-owned blob memory chunk by chunk without buffering the whole payload.
   */
  async openBlobWriter(options?: BlobWriteOptions): Promise<BlobWriter> {
    const params: Record<string, unknown> = {}
    if (options?.totalLen !== undefined) {
      params.total_len = options.totalLen
    }
    const begin = await this.#runtime.call('blob_write_begin', params, this.#ctxId) as
      | { upload_id?: number }
      | undefined
    const uploadId = begin?.upload_id
    if (typeof uploadId !== 'number') {
      throw new Error('host did not return a valid upload_id for streaming blob_write')
    }
    return new BlobWriter(this.#runtime, this.#ctxId, uploadId, blobChunkLimit(this.#runtime))
  }

  /**
   * Open a streaming {@link BlobReader} for consuming a host-owned {@link BlobRef}
   * chunk by chunk (`for await (const chunk of reader)`), or `undefined` if not found.
   */
  async openBlobReader(reference: BlobRef): Promise<BlobReader | undefined> {
    const { header, binary } = await this.#runtime.callRaw(
      'blob_read',
      { reference },
      this.#ctxId,
    )
    const value = header?.value as
      | (GetResult & { len?: number; complete?: boolean; read_id?: number })
      | undefined
    if (!value || !value.found) {
      return undefined
    }
    const initial = new Uint8Array(binary.buffer, binary.byteOffset, binary.byteLength)
    const complete = value.complete !== false
    const totalLen = typeof value.len === 'number' ? value.len : initial.byteLength
    const readId = complete ? undefined : value.read_id
    if (!complete && typeof readId !== 'number') {
      throw new Error('host returned incomplete chunked blob_read metadata')
    }
    return new BlobReader(
      this.#runtime,
      this.#ctxId,
      totalLen,
      initial,
      readId,
      complete,
      blobChunkLimit(this.#runtime),
    )
  }

  /**
   * Read the bytes of a host-owned {@link BlobRef}, or `undefined` if not found.
   * Large blobs are transparently reassembled across chunks.
   */
  async readBlob(reference: BlobRef): Promise<Uint8Array | undefined> {
    const { header, binary } = await this.#runtime.callRaw(
      'blob_read',
      { reference },
      this.#ctxId,
    )
    const value = header?.value as
      | (GetResult & { len?: number; complete?: boolean; read_id?: number })
      | undefined
    if (!value || !value.found) {
      return undefined
    }
    if (value.complete !== false) {
      return new Uint8Array(binary.buffer, binary.byteOffset, binary.byteLength)
    }

    const totalLen = value.len
    const readId = value.read_id
    if (typeof totalLen !== 'number' || typeof readId !== 'number') {
      throw new Error('host returned incomplete chunked blob_read metadata')
    }

    const out = new Uint8Array(totalLen)
    let offset = binary.byteLength
    if (offset > totalLen) {
      void this.#runtime.call('blob_read_abort', { read_id: readId }, this.#ctxId).catch(() => {})
      throw new Error(`blob_read chunk exceeded declared length ${totalLen}`)
    }
    out.set(binary, 0)

    const chunkLimit = blobChunkLimit(this.#runtime)
    try {
      while (offset < totalLen) {
        const next = await this.#runtime.callRaw(
          'blob_read_chunk',
          { read_id: readId, offset, max_len: chunkLimit },
          this.#ctxId,
        )
        const chunk = next.binary
        if (chunk.byteLength === 0) {
          throw new Error(`blob_read_chunk returned empty slice at offset ${offset}/${totalLen}`)
        }
        if (offset + chunk.byteLength > totalLen) {
          throw new Error(`blob_read_chunk exceeded declared length ${totalLen}`)
        }
        out.set(chunk, offset)
        offset += chunk.byteLength
        const meta = next.header?.value as { complete?: boolean } | undefined
        if (meta?.complete) {
          break
        }
      }
      return out
    } catch (err) {
      void this.#runtime.call('blob_read_abort', { read_id: readId }, this.#ctxId).catch(() => {})
      throw err
    }
  }

  /** Explicitly release a blob reference handle earlier than fiber disposal. */
  async releaseBlob(handle: number): Promise<boolean> {
    return Boolean(await this.#runtime.call('blob_release', { handle: Number(handle) }, this.#ctxId))
  }
}
