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

Declare every service in `provides`. The host reserves all names in the component's isolation group before running `apply`. If another fiber owns a name, the component waits until that fiber releases it. A reservation survives a restart. Consumers see a value only after its owner publishes it with `ctx.set` or `ctx.setRpc`.

`ctx.setRpc` publishes the handler and its metadata in a single write. Replacing the service with `ctx.setRpc` or `ctx.set` releases its previous RPC handler. Clients can keep the same `ctx.service('greeter')` proxy across RPC replacements.

For a service whose name or isolation group is chosen at runtime, install a child component. Its fiber owns the declaration and withdraws the value on disposal.

```ts
const local = ctx.isolate('cache')
const child = await local.use({
  provides: ['cache'],
  apply(inner) {
    inner.set('cache', { limit: 64 })
  },
})
await child.dispose()
```

The host rejects writes through an undeclared or differently isolated context. Even unawaited writes are checked before the enclosing callback completes.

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
