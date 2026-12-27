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
} from '../dist/sdk.mjs'

interface GreeterConfig {
  greeting: string
}

interface GreeterApi {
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

const defined = defineComponent({
  name: 'typed-greeter',
  inject: { required: ['db'], optional: ['metrics'] },
  provides: ['greeter'],
  Config: schema,
  apply(ctx: Context, config: GreeterConfig) {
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
    const _wf: Promise<string> = ctx.waterfall<string>('transform', 'init')
    const _level: 0 = logLevel.DEBUG
    const _handle: FiberHandle = ctx.use(defined, config)
    void [_greet, _ping, _get, _bail, _wf, _level, _handle]
  },
})

const viaNamespace = Component.define({
  apply(_ctx: Context, _config: unknown) {},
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
  assert.equal(typeof fnComp, 'function')
  assert.equal(typeof clsCheck, 'function')
})
