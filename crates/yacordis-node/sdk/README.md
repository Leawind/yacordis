# @yacordis/sdk

TypeScript/Node.js SDK for [yacordis](https://github.com/Leawind/yacordis) out-of-process components.

## Install

[`yacordis-node`](https://crates.io/crates/yacordis-node) injects [`@yacordis/sdk`](https://www.npmjs.com/package/@yacordis/sdk) at runtime. Install the package for TypeScript types and autocomplete.

```bash
npm install -D @yacordis/sdk
```

## Usage

```ts
import { defineComponent } from '@yacordis/sdk'

export default defineComponent({
  name: 'greeter',
  inject: ['database'],
  provides: ['greeter'],
  apply(ctx, config: { greeting?: string }) {
    ctx.setRpc('greeter', {
      async greet(user: string) {
        return `${config.greeting ?? 'hello'}, ${user}`
      },
    })
  },
})
```

Declare every service in `provides`. The host reserves all names in the component's isolation group before running `apply`. If another fiber owns a name, the component waits until that fiber releases it. A reservation survives a restart. An active provider satisfies a name-only injection even if it has not assigned the service yet. In that case `await ctx.get(name)` returns `undefined` and `await ctx.has(name)` returns `false`. To guarantee a value at startup, publish it with `ctx.set` or `ctx.setRpc` before `apply` completes.

`ctx.setRpc` publishes the handler and its metadata in a single write. Replacing the service with `ctx.setRpc` or `ctx.set` releases its previous RPC handler. Clients can keep the same `ctx.service('greeter')` proxy across RPC replacements.

`ctx.service(name)` sends each method's argument list in one `call_rpc_positional` request. A single array or `null` stays one argument when a service switches between Node and native implementations. Use the matching host and runner. For a pre-encoded payload, `ctx.callRpc(name, method, payload)` still uses `call_rpc`.

The host rejects writes through an undeclared or differently isolated context. Even unawaited writes are checked before the enclosing callback completes.

## Sharing an isolated service

`ctx.isolate('cache')` creates a fresh group each time. To share just one service between branches, pass the same symbol in both places. Install a child component in the derived context to own the declaration. Disposing that child withdraws the value from both branches.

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

Two calls to `Symbol('tenant')` create distinct groups. Keep the symbol at module scope to reuse it across component restarts. Modules in the same worker can import the same symbol or use `Symbol.for('tenant')`. Each worker has its own namespace, even for registered symbols. Prefer `Symbol()` for short-lived groups because the JavaScript registry keeps `Symbol.for` keys alive.

## Event callers

The context captured at registration keeps its service bindings. The listener's second argument and `ctx.caller` both refer to the context that dispatched the event. Middleware receives it as the third argument, and RPC methods receive it as `this.caller`.

```ts
ctx.on('describe', async (_, caller) => ({
  listener: await ctx.get('tenant'),
  sender: await caller?.get('tenant'),
}))
```

`ctx.caller` follows the current invocation across `await`, including nested and concurrent calls. A background task running after the callback finishes sees `undefined`. Use middleware's `next` only within its original invocation.

Registering a listener or effect through `caller` or `caller.isolate(...)` attaches it to the dispatcher's fiber. Its captured context remains usable for that registration's lifetime. Avoid saving a caller for unrelated later work. A caller-owned registration can outlive the component that created it. Dispose it or its owning fiber before unloading the worker.

## Type declarations

Augment `Services` and `Events` for end-to-end type inference.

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
