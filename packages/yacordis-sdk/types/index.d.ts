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

export type Disposer = () => void | Promise<void>

export interface AsyncDisposable<T = Disposer> extends PromiseLike<T> {
  (): Promise<boolean>
}

export interface FiberHandle extends PromiseLike<FiberHandle> {
  (): Promise<boolean>
  dispose(): Promise<boolean>
  update(config: unknown): Promise<void>
  state(): Promise<'pending' | 'active' | 'failed' | 'disposed'>
}

export interface ContextFiber {
  readonly signal: AbortSignal
}

export type LogLevel = 'debug' | 'info' | 'warn' | 'error' | number

export type EventListener<Args = any, Ret = any> = (
  args: Args,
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
  provide(name: string, value: unknown): AsyncDisposable<AsyncDisposable>
  set(name: string, value: unknown): AsyncDisposable<AsyncDisposable>
  intercept(name: string, patch: unknown): AsyncDisposable<AsyncDisposable>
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

export const logLevel: {
  readonly DEBUG: 0
  readonly INFO: 1
  readonly WARN: 2
  readonly ERROR: 3
}
