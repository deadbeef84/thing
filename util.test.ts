import assert from 'node:assert/strict'
import { test } from 'node:test'
import { EMPTY, of, take } from 'rxjs'
import { Thing } from './index.ts'
import {
  debounce,
  firstValueFrom,
  fromAsyncGenerator,
  fromRx,
  operator,
  pipe,
  throttle,
  transformRx,
} from './util.ts'

test('transformRx take(1) delivers its value before completion', (t) => {
  const source = new Thing()
  const output = pipe(source, transformRx((stream) => stream.pipe(take(1))))
  const seen: unknown[] = []
  t.after(output.subscribe({
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  source.next(42)

  assert.deepEqual(seen, [42, 'done'])
})

test('an operator can emit and complete in the same callback', (t) => {
  const source = new Thing()
  const output = pipe(source, operator((destination) => (value) => {
    destination(value)
    destination.complete()
  }))
  const seen: unknown[] = []
  t.after(output.subscribe({
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  source.next(42)

  assert.deepEqual(seen, [42, 'done'])
})

test('an operator disposes its observer once when its output completes', (t) => {
  const source = new Thing<number>()
  let disposed = 0
  const output = pipe(source, operator<number, number>((destination) => ({
    next: destination,
    [Symbol.dispose]: () => disposed++,
  })))
  const seen: unknown[] = []
  const unsubscribe = output.subscribe({
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe
  t.after(unsubscribe)

  source.next(1)
  source.complete()
  unsubscribe()

  assert.deepEqual(seen, [1, 'done'], 'a missing complete handler forwards completion')
  assert.equal(disposed, 1)
})

test('an operator disposes its observer when its last observer leaves', (t) => {
  const source = new Thing(1)
  let disposed = 0
  const output = pipe(source, operator<number, number>((destination) => ({
    next: destination,
    [Symbol.dispose]: () => disposed++,
  })))
  const unsubscribe = output.subscribe(() => {}).unsubscribe
  t.after(unsubscribe)

  assert.equal(disposed, 0)
  unsubscribe()
  assert.equal(disposed, 1)
})

test('a stale operator destination cannot publish into a new subscription', (t) => {
  const source = new Thing('initial')
  const destinations: Array<(value: string) => void> = []
  const output = pipe(source, operator<string, string>((destination) => {
    destinations.push(destination)
    return destination
  }))
  const unsubscribe = output.subscribe(() => {}).unsubscribe
  t.after(unsubscribe)
  unsubscribe()

  const seen: unknown[] = []
  t.after(output.subscribe((value) => seen.push(value)).unsubscribe)
  destinations[0]('stale')

  assert.deepEqual(seen, ['initial'])
})

test('firstValueFrom rejects an empty completed source', { timeout: 1000 }, async () => {
  await assert.rejects(firstValueFrom(fromRx(EMPTY)), /without emitting a value/)
})

test('firstValueFrom preserves a value followed by synchronous completion', async () => {
  assert.equal(await firstValueFrom(fromRx(of(42))), 42)
})

test('async iteration preserves all synchronous Rx values before completion', async () => {
  const values: unknown[] = []
  for await (const value of fromRx(of(1, 2, 3))) {
    values.push(value)
  }
  assert.deepEqual(values, [1, 2, 3])
})

const timedOperators: Array<[string, typeof debounce, unknown[]]> = [
  ['debounce', debounce, [2, 'done']],
  ['throttle', throttle, [1, 2, 'done']],
]
for (const [name, createOperator, expected] of timedOperators) {
  test(`${name} flushes its trailing value before completion`, (t) => {
    t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
    const source = new Thing()
    const output = pipe(source, createOperator(100))
    const seen: unknown[] = []
    t.after(output.subscribe({
      next: (value) => seen.push(value),
      complete: () => seen.push('done'),
    }).unsubscribe)

    source.next(1)
    t.mock.timers.tick(25)
    source.next(2)
    source.complete()
    t.mock.timers.tick(100)

    assert.deepEqual(seen, expected)
  })
}

test('disposing debounce cancels emissions from the old subscription', (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const source = new Thing('old')
  const output = pipe(source, debounce(100))
  const dispose = output.subscribe(() => {}).unsubscribe
  t.after(dispose)
  t.mock.timers.tick(50)
  dispose()
  source.next('new')

  const seen: unknown[] = []
  t.after(output.subscribe((value) => seen.push(value)).unsubscribe)
  t.mock.timers.tick(50)

  assert.deepEqual(seen, [], 'the old subscription must not publish into the new one')
  t.mock.timers.tick(50)
  assert.deepEqual(seen, ['new'])
})

test('disposing throttle cancels its old trailing emission', (t) => {
  t.mock.timers.enable({ apis: ['Date', 'setTimeout'], now: 1000 })
  const source = new Thing('initial')
  const output = pipe(source, throttle(100))
  const dispose = output.subscribe(() => {}).unsubscribe
  t.after(dispose)
  source.next('old')
  t.mock.timers.tick(50)
  dispose()
  source.next('new')

  const seen: unknown[] = []
  t.after(output.subscribe((value) => seen.push(value)).unsubscribe)
  assert.equal(seen.at(-1), 'new')
  seen.length = 0
  t.mock.timers.tick(50)

  assert.deepEqual(seen, [], 'the old trailing timer must have been cancelled')
})

test('a cancelled generator subscription cannot complete an active subscription', async (t) => {
  const gates = Array.from({ length: 3 }, () => Promise.withResolvers<void>())
  let closed = false
  async function* generate() {
    try {
      for (let index = 0; index < gates.length; index++) {
        await gates[index].promise
        yield index + 1
      }
    } finally {
      closed = true
    }
  }
  const generator = generate()
  const source = fromAsyncGenerator(generator)
  const disposeFirst = source.subscribe(() => {}).unsubscribe
  disposeFirst()
  const seen: unknown[] = []
  const disposeSecond = source.subscribe({
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe
  t.after(async () => {
    disposeFirst()
    disposeSecond()
    for (const gate of gates) gate.resolve()
    await generator.return(undefined)
  })

  gates[0].resolve()
  await new Promise((resolve) => setImmediate(resolve))
  gates[1].resolve()
  await new Promise((resolve) => setImmediate(resolve))

  assert.ok(seen.includes(2), 'the new subscription should receive generator values')
  assert.equal(closed, false, 'the generator still has a pending third value')
  assert.equal(seen.includes('done'), false)

  gates[2].resolve()
  await new Promise((resolve) => setImmediate(resolve))
  assert.equal(seen.at(-1), 'done')
})
