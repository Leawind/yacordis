# @yacordis/sdk

Node.js and TypeScript SDK for writing out-of-process [yacordis](https://github.com/Leawind/yacordis) components.

## Install (for TypeScript types)

`yacordis-node` injects `@yacordis/sdk` at runtime automatically, so external components do not need `node_modules` to run. Install it as a devDependency for full TypeScript type checking and IDE autocomplete:

```bash
npm install -D @yacordis/sdk
```

## Writing a Component

`defineComponent` infers `ctx` and `config` automatically from any [Standard Schema v1](https://standardschema.dev/) validator (Zod, Valibot, ArkType, etc.) or validator function. Named module exports, default functions, and default classes (with optional `async [Service.init]()`) are also supported.

```ts
import { defineComponent } from '@yacordis/sdk'

export default defineComponent({
  name: 'greeter',
  inject: ['database'],
  provides: ['greeter'],
  Config: (raw) => ({
    greeting: typeof (raw as { greeting?: unknown })?.greeting === 'string'
      ? (raw as { greeting: string }).greeting
      : 'hello',
  }),
  apply(ctx, config) {
    // `ctx` is `Context`, `config` is `{ greeting: string }` automatically
    ctx.provideService('greeter', {
      async greet(user: string) {
        const db = await ctx.get('database')
        return { message: `${config.greeting}, ${user}`, db }
      },
    })

    ctx.effect(() => {
      const timer = setInterval(() => ctx.emit('greeter/tick', {}), 60_000)
      return () => clearInterval(timer)
    })
  },
})
```

## Typed Services & Events (Module Augmentation)

Augment `Services` and `Events` via `declare module '@yacordis/sdk'` for automatic inference across `get`, `provide`, `set`, `intercept`, `service`, `on`, `once`, `emit`, `bail`, `serial`, and `parallel`:

```ts
declare module '@yacordis/sdk' {
  interface Services {
    database: { url: string }
    greeter: { greet(user: string): { message: string } }
  }
  interface Events {
    'math/double': (args: { n: number }) => number
  }
}
```

## Semantics

- **Optimistic registrations** (`provide`, `set`, `intercept`, `provideSchema`, `provideService`, `on`, `once`, `emit`, `middleware`, `effect`, `use`, `inject`, `isolate`, `log`) pipeline over the IPC channel and flush before the enclosing callback finishes; every registration reverts automatically in reverse order when the fiber disposes.
- **Host queries & async dispatch** (`get`, `has`, `bail`, `serial`, `parallel`, `callRpc`, `waterfall`, `writeBlob`, `readBlob`, `releaseBlob`, `fiber.setInject`) return promises.
- **Cancellation & updates**: `ctx.fiber.signal` is a standard `AbortSignal` aborted on unload/cancel; `ctx.fiber.onUpdate(handler)` can apply config updates in place by skipping `next()`.
- **RPC & caller tracking**: `ctx.provideService(name, methods)` and `ctx.service(name)` dispatch over `serial` while forwarding `this.caller` (`ctx.caller`) scoped to the remote caller's fiber.
