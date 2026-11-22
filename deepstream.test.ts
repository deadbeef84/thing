import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { test } from 'node:test'
import { kSuspended, observe } from './index.ts'
import { State, records, publish } from './test-support/deepstream-client.ts'

// The adapter normally connects at import time. Redirect that one import so
// these tests never open a connection or depend on a running Deepstream server.
const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === '@nxtedition/deepstream.io-client-js') {
      return nextResolve(new URL('./test-support/deepstream-client.ts', import.meta.url).href, context)
    }
    return nextResolve(specifier, context)
  },
})
let Record: typeof import('./deepstream.ts').Record
try {
  ;({ Record } = await import('./deepstream.ts'))
} finally {
  hooks.deregister()
}

test('a Record can unsubscribe and resubscribe without losing updates or references', (t) => {
  const thing = new Record('resubscribe')
  const raw = records.get(thing.name)!
  const disposeFirst = thing.subscribe(() => {})
  t.after(disposeFirst)
  publish(raw, { state: State.SERVER, data: { value: 1 } })
  disposeFirst()
  assert.equal(raw.refs, 0)

  const seen: unknown[] = []
  const disposeSecond = thing.subscribe((value) => seen.push(value))
  t.after(disposeSecond)
  assert.equal(raw.refs, 1)
  publish(raw, { data: { value: 2 } })
  assert.deepEqual(seen.at(-1), { value: 2 })

  disposeSecond()
  assert.equal(raw.refs, 0)
})

test('a Record withholds data until its minimum readiness state is reached', (t) => {
  const thing = new Record('minimum-state', State.PROVIDER)
  const raw = records.get(thing.name)!
  const seen: unknown[] = []
  t.after(thing.subscribe((value) => seen.push(value)))

  publish(raw, { state: State.SERVER, data: { cached: true } })
  assert.equal(thing.isSuspended, true)
  assert.deepEqual(seen, [])

  publish(raw, { state: State.PROVIDER, data: { ready: true } })
  assert.equal(thing.isSuspended, false)
  assert.deepEqual(seen, [{ ready: true }])
})

test('Record state and version observers see updates below the data readiness threshold', (t) => {
  const thing = new Record('metadata', State.PROVIDER)
  const raw = records.get(thing.name)!
  const seen: unknown[] = []
  t.after(observe(() => [thing.state, thing.version], (value) => seen.push(value)))

  publish(raw, { state: State.SERVER, version: '1-server' })
  publish(raw, { state: State.PROVIDER, version: '2-provider' })
  publish(raw, { state: State.CLIENT })

  assert.deepEqual(seen, [
    [State.VOID, ''],
    [State.SERVER, '1-server'],
    [State.PROVIDER, '2-provider'],
    [State.CLIENT, '2-provider'],
  ])
})

test('a ready Record suspends again when readiness falls below its minimum', (t) => {
  const thing = new Record('lost-readiness', State.PROVIDER)
  const raw = records.get(thing.name)!
  t.after(thing.subscribe(() => {}))
  publish(raw, { state: State.PROVIDER, data: { ready: true } })
  assert.deepEqual(thing.data, { ready: true })

  publish(raw, { state: State.CLIENT })

  assert.equal(thing.isSuspended, true)
  assert.throws(() => thing.data, (error) => error === kSuspended)
})

test('a Record reads data that became ready before subscription attached', (t) => {
  const thing = new Record('ready-before-subscription')
  const raw = records.get(thing.name)!
  publish(raw, { state: State.SERVER, data: { value: 42 } })

  const seen: unknown[] = []
  t.after(thing.subscribe((value) => seen.push(value)))

  assert.deepEqual(seen, [{ value: 42 }])
  assert.equal(thing.isSuspended, false)
})

test('a Record refreshes updates received while it was unobserved', (t) => {
  const thing = new Record('updated-while-idle')
  const raw = records.get(thing.name)!
  const dispose = thing.subscribe(() => {})
  t.after(dispose)
  publish(raw, { state: State.SERVER, data: { value: 1 } })
  dispose()
  publish(raw, { data: { value: 2 } })

  const seen: unknown[] = []
  t.after(thing.subscribe((value) => seen.push(value)))

  assert.deepEqual(seen, [{ value: 2 }])
})
