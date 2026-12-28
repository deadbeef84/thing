import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Thing } from './index.ts'
import { debounce, fromAsyncGenerator, pipe, throttle } from './util.ts'

const nextTurn = () => new Promise((resolve) => setImmediate(resolve))

test('an error cancels a pending debounced value', (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const source = new Thing()
  const output = pipe(source, debounce(100))
  const failure = new Error('source failed')
  const seen: unknown[] = []
  t.after(output.subscribe({
    next: (value) => seen.push(value),
    error: (error) => seen.push(error),
  }).unsubscribe)

  source.next(1)
  source.error(failure)
  t.mock.timers.tick(100)

  assert.deepEqual(seen, [failure])
})

test('throttle completes without repeating a value that was already emitted', (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const source = new Thing()
  const output = pipe(source, throttle(100))
  const seen: unknown[] = []
  t.after(output.subscribe({
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  source.next(1)
  source.complete()
  t.mock.timers.tick(100)

  assert.deepEqual(seen, [1, 'done'])
})

test('a generator is closed when nobody resubscribes before its next value', async () => {
  const gate = Promise.withResolvers<void>()
  let closed = false
  async function* generate() {
    try {
      yield 1
      await gate.promise
      yield 2
      yield 3
    } finally {
      closed = true
    }
  }
  const source = fromAsyncGenerator(generate())
  const dispose = source.subscribe(() => {}).unsubscribe
  await nextTurn()
  dispose()

  gate.resolve()
  await nextTurn()

  assert.equal(closed, true)
  const seen: unknown[] = []
  source.subscribe({
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  })
  assert.deepEqual(seen, [2, 'done'])
})

test('a generator error reaches the subscriber', async (t) => {
  const failure = new Error('generator failed')
  async function* generate() {
    yield 1
    throw failure
  }
  const source = fromAsyncGenerator(generate())
  const seen: unknown[] = []
  t.after(source.subscribe({
    next: (value) => seen.push(value),
    error: (error) => seen.push(error),
  }).unsubscribe)

  await nextTurn()

  assert.deepEqual(seen, [1, failure])
})
