import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Thing, computed, kSuspended, observe } from './index.ts'

// Terminal operations must settle reads without waiting for another source event.
// Racing one event-loop turn makes failures report an assertion instead of hanging.
const kStillPending = { value: 'still pending', done: undefined } as const
const settledByNextTurn = <T>(promise: Promise<T>) =>
  Promise.race([
    promise,
    new Promise<typeof kStillPending>((resolve) => setImmediate(() => resolve(kStillPending))),
  ])

test('a value emitted inside an observer is delivered before completion', (t) => {
  const trigger = new Thing(false)
  const output = new Thing()
  const seen: unknown[] = []
  t.after(trigger.subscribe((enabled) => {
    if (enabled) {
      output.next(42)
      output.complete()
    }
  }).unsubscribe)
  t.after(output.subscribe({
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  trigger.next(true)

  assert.deepEqual(seen, [42, 'done'])
})

test('a diamond remains consistent when resubscribed after an idle update', (t) => {
  const source = new Thing(1)
  const left = computed(() => source.value * 2)
  const right = computed(() => source.value * 3)
  const checked = computed(() => {
    const a = left.value
    const b = right.value
    assert.equal(a / 2, b / 3, 'both branches must reflect the same source value')
    return a + b
  })
  const errors: unknown[] = []
  const dispose = checked.subscribe({ error: (error) => errors.push(error) }).unsubscribe
  t.after(dispose)
  dispose()
  source.next(2)

  const seen: unknown[] = []
  t.after(checked.subscribe({
    next: (value) => seen.push(value),
    error: (error) => errors.push(error),
  }).unsubscribe)
  source.next(3)

  assert.deepEqual(errors, [])
  assert.ok(seen.length > 0)
  assert.ok(seen.every((value) => value === 10 || value === 15))
  assert.equal(seen[0], 10)
  assert.equal(seen.at(-1), 15)
})

test('switching a computed to a suspended dependency propagates loading', (t) => {
  const selectReady = new Thing(true)
  const ready = new Thing('ready')
  const pending = new Thing()
  const selected = computed(() => selectReady.value ? ready.value : pending.value)
  const seen: unknown[] = []
  t.after(observe(
    () => selected.isSuspended ? 'loading' : selected.value,
    (value) => seen.push(value),
  ).unsubscribe)

  selectReady.next(false)

  assert.equal(selected.isSuspended, true)
  assert.equal(seen.at(-1), 'loading')
  assert.throws(() => selected.value, (error) => error === kSuspended)

  pending.next('available')
  assert.equal(selected.isSuspended, false)
  assert.equal(seen.at(-1), 'available')
})

test('an unobserved computed read reflects source changes', () => {
  const source = new Thing(1)
  const doubled = computed(() => source.value * 2)

  source.next(3)

  assert.equal(doubled.value, 6)
})

test('a computed read stays current after its last subscriber leaves', (t) => {
  const source = new Thing(1)
  const doubled = computed(() => source.value * 2)
  const dispose = doubled.subscribe(() => {}).unsubscribe
  t.after(dispose)
  dispose()

  source.next(3)

  assert.equal(doubled.value, 6)
})

test('activation failures during dependency switching reach observer.error', (t) => {
  const enabled = new Thing(false)
  const failure = new Error('activation failed')
  const source = new Thing(kSuspended, () => { throw failure })
  const errors: unknown[] = []
  t.after(observe(() => enabled.value ? source.value : 0, {
    error: (error) => errors.push(error),
  }).unsubscribe)

  assert.doesNotThrow(() => enabled.next(true))
  assert.deepEqual(errors, [failure])
})

test('failed activation releases its reference so a later subscriber can retry', (t) => {
  const enabled = new Thing(false)
  let attempts = 0
  const source = new Thing(kSuspended, (thing) => {
    if (++attempts === 1) {
      throw new Error('first activation failed')
    }
    thing.next(42)
  })
  t.after(observe(() => enabled.value ? source.value : 0, { error: () => {} }).unsubscribe)
  // Error routing is tested separately; here we check cleanup even if it escapes.
  try {
    enabled.next(true)
  } catch {}

  const seen: unknown[] = []
  t.after(source.subscribe((value) => seen.push(value)).unsubscribe)

  assert.equal(attempts, 2)
  assert.deepEqual(seen, [42])
})

for (const error of [undefined, null, false, 0, '']) {
  test(`error(${JSON.stringify(error)}) delivers an error, not the previous value`, (t) => {
    const source = new Thing(42)
    const seen: unknown[] = []
    t.after(source.subscribe({
      next: (value) => seen.push(['next', value]),
      error: (error) => seen.push(['error', error]),
    }).unsubscribe)

    source.error(error)

    assert.deepEqual(seen, [['next', 42], ['error', error]])
  })
}

test('async iterator reads remain done after completion is consumed', async (t) => {
  const source = new Thing()
  const iterator = source[Symbol.asyncIterator]()
  t.after(() => iterator.return())
  source.complete()

  assert.equal((await settledByNextTurn(iterator.next())).done, true)
  assert.equal((await settledByNextTurn(iterator.next())).done, true)
})

test('async iterator return settles an outstanding read', async (t) => {
  const source = new Thing()
  const iterator = source[Symbol.asyncIterator]()
  t.after(() => iterator.return())
  const pending = iterator.next()

  assert.equal((await iterator.return()).done, true)
  assert.equal((await settledByNextTurn(pending)).done, true)
})

test('async iterator return discards buffered values and ends future reads', async (t) => {
  const source = new Thing(42)
  const iterator = source[Symbol.asyncIterator]()
  t.after(() => iterator.return())

  await iterator.return()

  assert.equal((await settledByNextTurn(iterator.next())).done, true)
})
