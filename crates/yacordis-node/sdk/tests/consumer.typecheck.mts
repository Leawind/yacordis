// Compiled by `tsconfig.consumer.json` with `types: []` and `skipLibCheck: false`
// to prove `@yacordis/sdk` works cleanly without `@types/node` and supports
// full `declare module '@yacordis/sdk'` declaration merging.

import { defineComponent, type StandardSchemaV1 } from '@yacordis/sdk'

declare module '@yacordis/sdk' {
  interface Services {
    database: { url: string; pool: number }
    cache: { url: string; pool: number }
    calc: {
      version: number
      add(a: number, b: number): number
    }
  }

  interface Events {
    'math/double': (args: { n: number }) => number
    'app/ready': (args: { at: number }) => void
  }
}

interface MyConfig {
  prefix: string
}

const mySchema: StandardSchemaV1<MyConfig> = {
  '~standard': {
    version: 1,
    vendor: 'test',
    validate(value) {
      return { value: value as MyConfig }
    },
  },
}

export const plugin = defineComponent({
  name: 'consumer-check',
  inject: ['database', 'calc'],
  provides: ['cache'],
  Config: mySchema,
  async apply(ctx, config) {
    // 1. Automatic config inference without annotations.
    const prefix: string = config.prefix

    // 2. Declaration-merged Services inference.
    const db = await ctx.get('database')
    const url: string | undefined = db?.url
    ctx.intercept('database', { pool: 8 })
    await ctx.set('cache', { url: 'sqlite://mem', pool: 4 })
    ctx.isolate('database', Symbol('tenant'))
    // @ts-expect-error Isolation labels are symbols, even when the name is a string.
    ctx.isolate('database', 'tenant')

    const calc = ctx.service('calc')
    const sum: Promise<number> = calc.add(1, 2)

    // 3. Declaration-merged Events inference.
    ctx.on('math/double', (args) => {
      const doubled: number = args.n * 2
      return doubled
    })
    ctx.once('app/ready', (args) => {
      const ts: number = args.at
      void ts
    })
    ctx.emit('app/ready', { at: Date.now() })
    const res1: number | undefined = await ctx.serial('math/double', { n: 21 })
    const res2: number | undefined = await ctx.bail('math/double', { n: 21 })
    await ctx.parallel('app/ready', { at: 1 })

    // 4. Dynamic unaugmented service/event keys and explicit generics still work.
    const dyn = await ctx.get<{ ok: boolean }>('unregistered/svc')
    const dynOk: boolean | undefined = dyn?.ok
    const dynReply: string | undefined = await ctx.serial<string>('unregistered/evt', { x: 1 })

    // 5. Blob & AbortSignal work without `@types/node`.
    const ref1 = await ctx.writeBlob(new Uint8Array([1, 2, 3]))
    const ref2 = await ctx.writeBlob(new ArrayBuffer(4))
    const fetchInit: RequestInit = { signal: ctx.fiber.signal }

    void [prefix, url, sum, res1, res2, dynOk, dynReply, ref1, ref2, fetchInit]
  },
})
