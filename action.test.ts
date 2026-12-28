import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Thing, action, computed, observe } from './index.ts'

test('observers see all updates in an action at once', (t) => {
  const price = new Thing(100)
  const quantity = new Thing(2)
  const discount = new Thing(0.1)
  const subtotal = computed(() => price.value * quantity.value)
  const total = computed(() => subtotal.value * (1 - discount.value))
  const seen: unknown[] = []
  t.after(observe(
    () => [subtotal.value, total.value],
    (value) => seen.push(value),
  ).unsubscribe)

  action(() => {
    price.next(90)
    quantity.next(3)
    discount.next(0.5)
  })

  assert.deepEqual(seen, [[200, 180], [270, 135]])
})

test('observers are not notified until the action exits', (t) => {
  const source = new Thing(1)
  const seen: unknown[] = []
  t.after(observe(source, (value) => seen.push(value)).unsubscribe)

  action(() => {
    source.next(2)
    assert.deepEqual(seen, [1])
    source.next(3)
    assert.deepEqual(seen, [1])
  })

  assert.deepEqual(seen, [1, 3])
})

test('nested actions notify only when the outermost action exits', (t) => {
  const source = new Thing(1)
  const seen: unknown[] = []
  t.after(observe(source, (value) => seen.push(value)).unsubscribe)

  action(() => {
    action(() => source.next(2))
    assert.deepEqual(seen, [1])
    source.next(3)
  })

  assert.deepEqual(seen, [1, 3])
})

test('action returns the result of its function', () => {
  assert.equal(action(() => 42), 42)
})

test('reads inside an action see the latest values', (t) => {
  const source = new Thing(1)
  const observed = computed(() => source.value * 2)
  const unobserved = computed(() => source.value * 3)
  t.after(observe(observed, () => {}).unsubscribe)

  const read = action(() => {
    source.next(5)
    return [source.value, observed.value, unobserved.value]
  })

  assert.deepEqual(read, [5, 10, 15])
})

test('an action flushes its updates and rethrows when its function throws', (t) => {
  const source = new Thing(1)
  const seen: unknown[] = []
  t.after(observe(source, (value) => seen.push(value)).unsubscribe)
  const failure = new Error('action failed')

  assert.throws(
    () => action(() => {
      source.next(2)
      throw failure
    }),
    (error) => error === failure,
  )

  assert.deepEqual(seen, [1, 2])
  source.next(3)
  assert.deepEqual(seen, [1, 2, 3])
})

test('reads inside an action do not subscribe the enclosing observer', (t) => {
  const trigger = new Thing(1)
  const other = new Thing('a')
  let runs = 0
  t.after(observe(() => {
    runs++
    trigger.value
    action(() => other.value)
  }, () => {}).unsubscribe)

  other.next('b')
  assert.equal(runs, 1)
  trigger.next(2)
  assert.equal(runs, 2)
})

test('reads inside an action do not activate sources', () => {
  let activations = 0
  const source = new Thing(1, () => {
    activations++
  })

  assert.equal(action(() => source.value), 1)
  assert.equal(activations, 0)
})

test('an action inside an observer is delivered in the same flush', (t) => {
  const source = new Thing(1)
  const left = new Thing(0)
  const right = new Thing(0)
  t.after(observe(source, (value) => {
    action(() => {
      left.next(value)
      right.next(-value)
    })
  }).unsubscribe)
  const seen: unknown[] = []
  t.after(observe(() => [left.value, right.value], (value) => seen.push(value)).unsubscribe)
  seen.length = 0

  source.next(2)

  assert.deepEqual(seen, [[2, -2]])
})

test('a value set before completion in an action is delivered', (t) => {
  const source = new Thing(1)
  const seen: unknown[] = []
  t.after(observe(source, {
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  action(() => {
    source.next(2)
    source.complete()
  })

  assert.deepEqual(seen, [1, 2, 'done'])
})

test('a value set before completion in an action reaches computed observers', (t) => {
  const source = new Thing(1)
  const doubled = computed(() => source.value * 2)
  const seen: unknown[] = []
  t.after(observe(() => ({ doubled: doubled.value }), {
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  action(() => {
    source.next(2)
    source.complete()
  })

  assert.deepEqual(seen, [{ doubled: 2 }, { doubled: 4 }, 'done'])
})

test('a value set before all dependencies complete in an action is delivered', (t) => {
  const a = new Thing(1)
  const b = new Thing<number>()
  const seen: unknown[] = []
  t.after(observe(() => a.value + b.value, {
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  action(() => {
    b.next(2)
    a.complete()
    b.complete()
  })

  assert.deepEqual(seen, [3, 'done'])
})
