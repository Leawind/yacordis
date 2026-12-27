declare module '#sdk-runtime' {
  export * from '@yacordis/sdk'
  import type {
    ConfigSchema,
    Context as PublicContext,
    ContextFiber,
    FiberState,
    InjectDeclaration,
  } from '@yacordis/sdk'

  export interface NormalizedInject {
    required: string[]
    optional: string[]
  }

  export interface ComponentManifest {
    name?: string
    inject: NormalizedInject
    provides: string[]
  }

  export interface NormalizedComponent {
    manifest: ComponentManifest
    configSchema: ConfigSchema | undefined
    apply: (ctx: PublicContext, config: unknown) => unknown
  }

  export interface RawWireFrame {
    header: Record<string, unknown>
    binary: Uint8Array
  }

  export interface RuntimeBridge {
    nextHandleId(): number
    nextRpcId(): number
    nextContextId(): number
    currentCaller(): PublicContext | undefined
    registerCallback(entry: unknown): number
    inheritContextSignal(newCtxId: number, parentCtxId: number): void
    callRaw(op: string, params: Record<string, unknown>, ctxId: number, binary?: Uint8Array): Promise<RawWireFrame>
    call(op: string, params: Record<string, unknown>, ctxId: number, binary?: Uint8Array): Promise<unknown>
    callOptimistic(op: string, params: Record<string, unknown>, ctxId: number): Promise<unknown>
    disposeHandle(handleId: number): Promise<boolean>
    disposeFiber(handleId: number): Promise<boolean>
    updateFiber(handleId: number, config: unknown): Promise<void>
    setFiberInject(handleId: number, deps: InjectDeclaration): Promise<void>
    fiberState(handleId: number): Promise<FiberState>
  }

  export function normalizeInject(inject?: InjectDeclaration | null): NormalizedInject
  export function normalizeComponent(input: unknown): NormalizedComponent
  export function validateConfig(schema: unknown, config: unknown): Promise<unknown>
}
