# @yacordis/sdk

Node.js and TypeScript SDK for writing out-of-process [yacordis](https://github.com/Leawind/yacordis) components.

## Writing a Component

Components accept the standard Cordis shapes (named module exports, `defineComponent`, default function, or default class):

```js
export const name = 'greeter'
export const inject = ['database']
export const provides = ['greeter']

export function apply(ctx, config) {
  ctx.provide('greeter', { greeting: config.greeting ?? 'hello' })

  ctx.on('greet', async (args) => {
    const db = await ctx.get('database')
    return { message: `${config.greeting}, ${args.user}`, db }
  })

  ctx.effect(() => {
    const timer = setInterval(() => ctx.emit('greeter/tick', {}), 60_000)
    return () => clearInterval(timer)
  })
}
```

Write/registration methods (`provide`, `set`, `intercept`, `on`, `once`, `emit`, `effect`, `use`, `inject`, `isolate`, `log`) execute optimistically over the FIFO channel and flush before the enclosing callback completes. Host query methods (`get`, `has`, `bail`, `writeBlob`, `readBlob`, `releaseBlob`) return promises.
