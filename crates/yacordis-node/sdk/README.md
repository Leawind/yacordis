# @yacordis/sdk

TypeScript/Node.js SDK for [yacordis](https://github.com/Leawind/yacordis) out-of-process components.

## Install

[`yacordis-node`](https://crates.io/crates/yacordis-node) injects [`@yacordis/sdk`](https://www.npmjs.com/package/@yacordis/sdk) at runtime; install it only for TypeScript types and autocomplete:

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
    ctx.provideService('greeter', {
      async greet(user: string) {
        return `${config.greeting ?? 'hello'}, ${user}`
      },
    })
  },
})
```

Augment `Services` and `Events` for end-to-end type inference:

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
