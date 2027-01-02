# @yacordis/sdk

Write components for [yacordis-node](https://crates.io/crates/yacordis-node). The runner supplies the SDK at runtime. Install it locally for TypeScript types and editor support.

```bash
npm install -D @yacordis/sdk
```

## Publish a service

Save this component as `greeter.mts`.

```ts
import { defineComponent } from '@yacordis/sdk'

export default defineComponent({
  name: 'greeter',
  provides: ['greeter'],
  async apply(ctx, config: { greeting?: string }) {
    await ctx.setRpc('greeter', {
      greet(user: string) {
        return `${config.greeting ?? 'Hello'}, ${user}`
      },
    })
  },
})
```

Declare every service in `provides`. The host reserves all names together in the component's isolation group. A conflict delays activation until the owner releases the name. Reservations survive restarts. The host checks ownership even for unawaited writes.

Use `ctx.set` for JSON and `ctx.setRpc` for methods. Publish before `apply` finishes if dependents need a value immediately. An active provider satisfies a name-only `inject` even when `get` still returns `undefined` and `has` returns `false`.

A client can call `await ctx.service('greeter').greet('Ada')`. The proxy resolves the current endpoint on each call and preserves positional arguments, including a single array or `null`. Use `ctx.callRpc(name, method, payload)` for a pre-encoded payload. Reassigning the service retires the previous handler.

## Share an isolated service

Inside `apply`, pass the same symbol to share one service across branches. Omitting the symbol creates a fresh group.

```ts
const group = Symbol('tenant')
const writer = ctx.isolate('cache', group)
const reader = ctx.isolate('database').isolate('cache', group)
const provider = await writer.use({
  provides: ['cache'],
  apply(inner) {
    inner.set('cache', { limit: 64 })
  },
})
const cache = await reader.get('cache') // { limit: 64 }
await provider.dispose()
```

Keep the symbol at module scope to reuse it after a component restart. Modules in one worker can share a symbol by import or via `Symbol.for`. Workers have separate namespaces.

## Event callers

The captured `ctx` belongs to the listener. The second argument and `ctx.caller` identify the dispatcher. Middleware receives the caller as its third argument and RPC methods as `this.caller`.

```ts
ctx.on('describe', async (_, caller) => ({
  listener: await ctx.get('tenant'),
  sender: await caller?.get('tenant'),
}))
```

`ctx.caller` follows the invocation across `await` and becomes `undefined` when it ends. Use middleware's `next` only during its invocation. Registering an effect through `caller` or a context derived from it attaches the effect to the dispatcher's fiber. Dispose these registrations or their owner before unloading the worker.

Await an RPC if the listener needs it to finish. Returning while the RPC is suspended cancels the call and rejects its promise. A timer that starts an RPC through `ctx` after the listener returns runs independently.

## Type declarations

Augment `Services` and `Events` in a TypeScript module for typed clients and listeners.

```ts
declare module '@yacordis/sdk' {
  interface Services {
    greeter: { greet(user: string): string }
  }
  interface Events {
    'math/double': (args: { n: number }) => number
  }
}
```
