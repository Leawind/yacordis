export type InjectMap = Record<string, boolean | null | undefined | Record<string, unknown>>

export interface InjectSpec {
  required?: string[]
  optional?: string[]
}

export type InjectDeclaration = readonly string[] | InjectSpec | InjectMap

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

export interface AsyncDisposable<T = Disposer> extends PromiseLike<T> {
  (): Promise<boolean>
}

export interface FiberHandle extends PromiseLike<FiberHandle> {
  (): Promise<boolean>
  dispose(): Promise<boolean>
  update(config: unknown): Promise<void>
  setInject(deps: InjectDeclaration): Promise<void>
  state(): Promise<'pending' | 'active' | 'failed' | 'disposed'>
}

export interface ContextFiber {
  readonly signal: AbortSignal
  middleware<Value = any, Ret = Value>(
    name: string,
    handler: MiddlewareHandler<Value, Ret>,
    options?: Omit<MiddlewareOptions, 'scope'>,
  ): AsyncDisposable<AsyncDisposable>
  onUpdate<Config = any, Ret = Config>(
    handler: MiddlewareHandler<Config, Ret>,
    options?: Omit<MiddlewareOptions, 'scope'>,
  ): AsyncDisposable<AsyncDisposable>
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
  [K in keyof T]: T[K] extends (...args: infer A) => infer R
    ? (...args: A) => Promise<Awaited<R>>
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
  new (ctx: Context, config: Config): any
}

export type Component<Config = any> =
  | ComponentObject<Config>
  | ComponentFunction<Config>
  | ComponentConstructor<Config>

export interface Context {
  readonly fiber: ContextFiber
  readonly caller?: Context
  provide(name: string, value: unknown): AsyncDisposable<AsyncDisposable>
  set(name: string, value: unknown): AsyncDisposable<AsyncDisposable>
  intercept(name: string, patch: unknown): AsyncDisposable<AsyncDisposable>
  provideSchema(name: string, schema: JsonSchema): AsyncDisposable<AsyncDisposable>
  provideService(
    name: string,
    methods: RpcMethods,
    options?: RpcServiceOptions,
  ): AsyncDisposable<AsyncDisposable>
  service<T = Record<string, (...args: any[]) => Promise<any>>>(name: string): RpcProxy<T>
  get<T = unknown>(name: string): Promise<T | undefined>
  has(name: string): Promise<boolean>
  on<Args = any, Ret = any>(
    name: string,
    listener: EventListener<Args, Ret>,
    options?: EventOptions,
  ): AsyncDisposable<AsyncDisposable>
  once<Args = any, Ret = any>(
    name: string,
    listener: EventListener<Args, Ret>,
  ): AsyncDisposable<AsyncDisposable>
  emit(name: string, args?: unknown): AsyncDisposable<AsyncDisposable>
  bail<T = unknown>(name: string, args?: unknown): Promise<T | undefined>
  middleware<Value = any, Ret = Value>(
    name: string,
    handler: MiddlewareHandler<Value, Ret>,
    options?: MiddlewareOptions,
  ): AsyncDisposable<AsyncDisposable>
  waterfall<Value = any>(name: string, init?: Value): Promise<Value>
  effect(setup: EffectSetup): AsyncDisposable<AsyncDisposable>
  effect(label: string, setup: EffectSetup): AsyncDisposable<AsyncDisposable>
  use<Config = any>(component: Component<Config>, config?: Config): FiberHandle
  component<Config = any>(component: Component<Config>, config?: Config): FiberHandle
  inject(
    deps: InjectDeclaration,
    callback: (ctx: Context) => any,
  ): FiberHandle
  isolate(name: string): Context
  log(level: LogLevel, message: string, target?: string): AsyncDisposable<AsyncDisposable>
  writeBlob(bytes: Uint8Array | ArrayBuffer | Buffer): Promise<BlobRef>
  readBlob(ref: BlobRef): Promise<Uint8Array | undefined>
  releaseBlob(handle: number): Promise<boolean>
}

export function defineComponent<C extends ComponentObject>(component: C): C

export const Component: {
  define: typeof defineComponent
}

export const Service: {
  readonly init: unique symbol
}

export const logLevel: {
  readonly DEBUG: 0
  readonly INFO: 1
  readonly WARN: 2
  readonly ERROR: 3
}
