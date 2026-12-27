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

Write/registration methods (`provide`, `set`, `intercept`, `provideSchema`, `provideService`, `on`, `once`, `emit`, `middleware`, `effect`, `use`, `inject`, `isolate`, `log`) execute optimistically over the FIFO channel and flush before the enclosing callback completes. Host query methods (`get`, `has`, `bail`, `serial`, `parallel`, `callRpc`, `waterfall`, `writeBlob`, `readBlob`, `releaseBlob`) and dynamic inject updates (`ctx.fiber.setInject`, `fiber.setInject`) return promises.

Class components may define an async `[Service.init]()` hook to perform asynchronous setup after construction and return cleanup disposers. Listeners and middleware receive the transient caller `Context` as their trailing argument (also readable via `ctx.caller`). `ctx.fiber.onUpdate(handler)` intercepts accepted config updates so a plugin can apply changes in place without restarting by skipping `next()`. `ctx.provideService(name, methods)` and `ctx.service(name)` wrap JSON metadata and `serial` events as an RPC proxy while preserving caller context tracking.
