import assert from 'node:assert/strict'
import test from 'node:test'

import {
  Component,
  type ComponentConstructor,
  type ComponentFunction,
  type Context,
  defineComponent,
  type FiberHandle,
  logLevel,
  Service,
  type StandardSchemaV1,
} from '@yacordis/sdk'

interface GreeterConfig {
  greeting: string
}

interface GreeterApi {
  version: number
  greet(who: string): string
  ping(): Promise<boolean>
}

const schema: StandardSchemaV1<GreeterConfig> = {
  '~standard': {
    version: 1,
    vendor: 'consumer-test',
    validate(value) {
      return { value: value as GreeterConfig }
    },
  },
}

// `ctx` and `config` are inferred automatically from `Config` without annotations.
const defined = defineComponent({
  name: 'typed-greeter',
  inject: { required: ['db'], optional: ['metrics'] },
  provides: ['greeter'],
  Config: schema,
  apply(ctx, config) {
    const _greeting: string = config.greeting
    ctx.effect(() => {})
    ctx.effect('named', () => {})
    ctx.fiber.onUpdate(async (nextConfig: GreeterConfig, next) => {
      return await next(nextConfig)
    })
    const api = ctx.service<GreeterApi>('greeter')
    const _greet: Promise<string> = api.greet('world')
    const _ping: Promise<boolean> = api.ping()
    const _get: Promise<GreeterConfig | undefined> = ctx.get<GreeterConfig>('cfg')
    const _bail: Promise<number | undefined> = ctx.bail<number>('count')
    const _serial: Promise<number | undefined> = ctx.serial<number>('count')
    const _parallel: Promise<void> = ctx.parallel('notify', { ok: true })
    const _rpc: Promise<boolean> = ctx.callRpc<boolean>('math', 'isEven', 4)
    const _wf: Promise<string> = ctx.waterfall<string>('transform', 'init')
    const _level: 0 = logLevel.DEBUG
    const _handle: FiberHandle = ctx.use(defined, config)
    void [_greeting, _greet, _ping, _get, _bail, _serial, _parallel, _rpc, _wf, _level, _handle]
  },
})

const viaNamespace = Component.define({
  Config: (raw) => ({ count: Number(raw ?? 0) }),
  apply(_ctx, config) {
    const _count: number = config.count
    void _count
  },
})

const explicitGeneric = defineComponent<GreeterConfig>({
  apply(_ctx, config) {
    const _g: string = config.greeting
    void _g
  },
})

const fnComp: ComponentFunction<GreeterConfig> = (_ctx, config) => {
  void config.greeting
}

class ClsComp {
  constructor(_ctx: Context, _config: GreeterConfig) {}
  async [Service.init]() {
    return () => {}
  }
}

const clsCheck: ComponentConstructor<GreeterConfig> = ClsComp

test('public consumer types compile under strict TypeScript', () => {
  assert.equal(defined.name, 'typed-greeter')
  assert.equal(typeof viaNamespace.apply, 'function')
  assert.equal(typeof explicitGeneric.apply, 'function')
  assert.equal(typeof fnComp, 'function')
  assert.equal(typeof clsCheck, 'function')
})
