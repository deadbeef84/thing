import assert from 'node:assert/strict'
import { test } from 'node:test'
import { Thing, computed, kSuspended, observe } from './index.ts'

test('the README graph emits only settled values for each update', (t) => {
  const price = new Thing(100)
  const quantity = new Thing(2)
  const discount = new Thing(0.1)
  const subtotal = computed(() => price.value * quantity.value)
  const total = computed(() => subtotal.value * (1 - discount.value))
  const seen: unknown[] = []
  t.after(observe(() => [subtotal.value, total.value], (value) => seen.push(value)).unsubscribe)
  seen.length = 0

  quantity.next(3)
  discount.next(0.2)
  price.next(200)

  assert.deepEqual(seen, [[300, 270], [300, 240], [600, 480]])
})

for (const reversed of [false, true]) {
  test(`a validating diamond computation stays subscribed (reversed: ${reversed})`, (t) => {
    const source = new Thing(1)
    const left = computed(() => source.value * 2)
    const middle = computed(() => source.value * 3)
    const right = computed(() => middle.value * 2)
    const checked = computed(() => {
      const [a, b] = reversed
        ? [right.value / 3, left.value]
        : [left.value, right.value / 3]
      assert.equal(a, b, 'both branches must reflect the same source value')
      return a
    })
    const seen: unknown[] = []
    const errors: unknown[] = []
    t.after(observe(checked, {
      next: (value) => seen.push(value),
      error: (error) => errors.push(error),
    }).unsubscribe)
    seen.length = 0

    source.next(2)
    source.next(3)

    assert.deepEqual(errors, [])
    assert.deepEqual(seen, [4, 6])
  })
}

test('consumers reading a source and its computation see a consistent pair', (t) => {
  const source = new Thing(1)
  const doubled = computed(() => source.value * 2)
  const seen: unknown[] = []
  t.after(observe(() => {
    const value = source.value
    assert.equal(doubled.value, value * 2)
    return value
  }, (value) => seen.push(value)).unsubscribe)
  seen.length = 0

  source.next(2)
  source.next(3)

  assert.deepEqual(seen, [2, 3])
})

test('new computed dependencies are refreshed before a conditional read', (t) => {
  const source = new Thing(0)
  const branch = computed(() => source.value * 2)
  const checked = computed(() => {
    const value = source.value
    if (value > 0) {
      assert.equal(branch.value, value * 2)
    }
    return value
  })
  const seen: unknown[] = []
  const errors: unknown[] = []
  // Register checked first so it runs before branch when the condition changes.
  t.after(observe(checked, {
    next: (value) => seen.push(value),
    error: (error) => errors.push(error),
  }).unsubscribe)
  t.after(observe(branch, () => {}).unsubscribe)
  seen.length = 0

  source.next(1)
  source.next(2)

  assert.deepEqual(errors, [])
  assert.deepEqual(seen, [1, 2])
})

test('observer writes settle computations before the next consumer runs', (t) => {
  const source = new Thing(0)
  const doubled = computed(() => source.value * 2)
  t.after(observe(source, (value) => {
    if (value === 1) {
      source.next(2)
    }
  }).unsubscribe)
  const seen: unknown[] = []
  t.after(observe(() => [source.value, doubled.value], (value) => seen.push(value)).unsubscribe)
  seen.length = 0

  source.next(1)

  assert.deepEqual(seen, [[2, 4]])
})

test('disposing a queued consumer prevents its notification and releases sources', (t) => {
  let cleanups = 0
  const source = new Thing(0, () => () => cleanups++)
  const doubled = computed(() => source.value * 2)
  let disposeOther: () => void
  const disposeFirst = observe(source, (value) => {
    if (value === 1) {
      disposeOther()
    }
  }).unsubscribe
  t.after(disposeFirst)
  const seen: unknown[] = []
  disposeOther = observe(doubled, (value) => seen.push(value)).unsubscribe
  t.after(disposeOther)
  seen.length = 0

  source.next(1)
  disposeFirst()

  assert.deepEqual(seen, [])
  assert.equal(cleanups, 1)
})

test('a throwing consumer does not prevent propagation or poison later updates', (t) => {
  const source = new Thing(0)
  const doubled = computed(() => source.value * 2)
  const error = new Error('consumer failed')
  t.after(observe(source, (value) => {
    if (value === 1) {
      throw error
    }
  }).unsubscribe)
  const seen: unknown[] = []
  t.after(observe(doubled, (value) => seen.push(value)).unsubscribe)
  seen.length = 0

  assert.throws(() => source.next(1), (caught) => caught === error)
  source.next(2)

  assert.deepEqual(seen, [2, 4])
})

for (const terminal of ['complete', 'error'] as const) {
  test(`a suspended diamond resumes and propagates ${terminal}`, (t) => {
    const source = new Thing<number>()
    const left = computed(() => source.value * 2)
    const right = computed(() => source.value * 3)
    const checked = computed(() => {
      const a = left.value
      const b = right.value
      assert.equal(a / 2, b / 3)
      return a + b
    })
    const seen: unknown[] = []
    const error = new Error('source failed')
    t.after(observe(checked, {
      next: (value) => seen.push(value),
      error: (error) => seen.push(error),
      complete: () => seen.push('done'),
    }).unsubscribe)

    assert.deepEqual(seen, [])
    source.next(1)
    source.next(2)
    source[terminal](error)
    source.next(3)

    assert.deepEqual(seen, [5, 10, terminal === 'error' ? error : 'done'])
  })
}

test('a computed is not evaluated before it is observed', (t) => {
  const source = new Thing(1)
  let runs = 0
  const doubled = computed(() => {
    runs++
    return source.value * 2
  })

  assert.equal(runs, 0)
  t.after(observe(doubled, () => {}).unsubscribe)
  assert.equal(runs, 1)
})

test('observing a computed emits its initial value once', (t) => {
  const source = new Thing(3)
  const doubled = computed(() => source.value * 2)
  const seen: unknown[] = []
  t.after(observe(doubled, (value) => seen.push(value)).unsubscribe)

  assert.deepEqual(seen, [6])
})

test('observing several computeds emits the initial value once', (t) => {
  const price = new Thing(100)
  const quantity = new Thing(2)
  const discount = new Thing(0.1)
  const subtotal = computed(() => price.value * quantity.value)
  const total = computed(() => subtotal.value * (1 - discount.value))
  const seen: unknown[] = []
  t.after(observe(
    () => ({ subtotal: subtotal.value, total: total.value }),
    (value) => seen.push(value),
  ).unsubscribe)

  assert.deepEqual(seen, [{ subtotal: 200, total: 180 }])
})

test('observing a chain of computeds emits the initial value once', (t) => {
  const source = new Thing(1)
  const a = computed(() => source.value + 1)
  const b = computed(() => a.value * 2)
  const c = computed(() => b.value + a.value)
  const seen: unknown[] = []
  t.after(observe(
    () => [source.value, a.value, b.value, c.value],
    (value) => seen.push(value),
  ).unsubscribe)

  assert.deepEqual(seen, [[1, 2, 4, 6]])

  source.next(2)

  assert.deepEqual(seen, [[1, 2, 4, 6], [2, 3, 6, 9]])
})

test('an unobserved computed is evaluated on each read', () => {
  const source = new Thing(1)
  let runs = 0
  const doubled = computed(() => {
    runs++
    return source.value * 2
  })

  assert.equal(runs, 0)
  assert.equal(doubled.value, 2)
  source.next(5)
  assert.equal(doubled.value, 10)
  assert.equal(runs, 2)
})

test('an unobserved computed read does not activate its sources', () => {
  let activations = 0
  const source = new Thing(1, () => {
    activations++
  })
  const doubled = computed(() => source.value * 2)

  assert.equal(doubled.value, 2)
  assert.equal(activations, 0)
})

test('an unobserved computed chain reads through to its sources', () => {
  const source = new Thing(1)
  const doubled = computed(() => source.value * 2)
  const quad = computed(() => doubled.value * 2)

  source.next(3)

  assert.equal(quad.value, 12)
})

test('an unobserved computed suspends and rethrows like its dependencies', () => {
  const pending = new Thing<number>()
  const failure = new Error('failed')
  const failing = new Thing<number>(kSuspended)
  failing.error(failure)
  const waiting = computed(() => pending.value + 1)
  const broken = computed(() => failing.value + 1)

  assert.equal(waiting.isSuspended, true)
  assert.throws(() => broken.value, (error) => error === failure)
  pending.next(1)
  assert.equal(waiting.value, 2)
})

test('an unobserved read of an observed computed uses its cached value', (t) => {
  const source = new Thing(1)
  let runs = 0
  const doubled = computed(() => {
    runs++
    return source.value * 2
  })
  t.after(observe(doubled, () => {}).unsubscribe)
  runs = 0

  assert.equal(doubled.value, 2)
  source.next(4)
  assert.equal(doubled.value, 8)
  assert.equal(runs, 1)
})

test('an unobserved read of a completed computed keeps its last value', () => {
  const source = new Thing(1)
  const doubled = computed(() => source.value * 2)
  const seen: unknown[] = []
  observe(doubled, {
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  })

  source.next(2)
  source.complete()

  assert.deepEqual(seen, [2, 4, 'done'])
  assert.equal(doubled.value, 4)
})

test('completing without a value change does not re-emit the final value', (t) => {
  const source = new Thing(1)
  const seen: unknown[] = []
  t.after(observe(() => ({ value: source.value }), {
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  source.next(2)
  source.complete()

  assert.deepEqual(seen, [{ value: 1 }, { value: 2 }, 'done'])
})

test('a suspended observation that completes without a value emits nothing', (t) => {
  const source = new Thing()
  const seen: unknown[] = []
  t.after(observe(source, {
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  source.complete()

  assert.deepEqual(seen, ['done'])
})

test('a dependency completing does not re-emit an unchanged value', (t) => {
  const a = new Thing(1)
  const b = new Thing(2)
  const sum = computed(() => a.value + b.value)
  const seen: unknown[] = []
  t.after(observe(() => ({ sum: sum.value }), {
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe)

  a.next(3)
  a.complete()
  b.next(4)
  b.complete()

  assert.deepEqual(seen, [{ sum: 3 }, { sum: 5 }, { sum: 7 }, 'done'])
})

test('a computed suspends when it switches to a suspended dependency', (t) => {
  const selectReady = new Thing(true)
  const ready = new Thing('ready')
  const pending = new Thing()
  const selected = computed(() => selectReady.value ? ready.value : pending.value)
  const seen: unknown[] = []
  t.after(observe(selected, (value) => seen.push(value)).unsubscribe)

  selectReady.next(false)

  assert.equal(selected.isSuspended, true)
  assert.throws(() => selected.value, (error) => error === kSuspended)
  assert.deepEqual(seen, ['ready'])

  pending.next('available')

  assert.equal(selected.isSuspended, false)
  assert.deepEqual(seen, ['ready', 'available'])
})

test('suspension propagates through a chain of computeds', (t) => {
  const source = new Thing(1)
  const doubled = computed(() => source.value * 2)
  const quad = computed(() => doubled.value * 2)
  const seen: unknown[] = []
  t.after(observe(
    () => quad.isSuspended ? 'loading' : quad.value,
    (value) => seen.push(value),
  ).unsubscribe)

  source.next(kSuspended)
  source.next(3)

  assert.deepEqual(seen, [4, 'loading', 12])
})

test('a resubscribed computed does not emit a value from before it was idle', (t) => {
  const source = new Thing(1)
  const doubled = computed(() => source.value * 2)
  const dispose = observe(doubled, () => {}).unsubscribe
  t.after(dispose)
  dispose()
  source.next(5)

  const seen: unknown[] = []
  t.after(observe(doubled, (value) => seen.push(value)).unsubscribe)

  assert.deepEqual(seen, [10])
})

test('a diamond resubscribed after an idle update stays consistent', (t) => {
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
  const dispose = observe(checked, { error: (error) => errors.push(error) }).unsubscribe
  t.after(dispose)
  dispose()
  source.next(2)

  const seen: unknown[] = []
  t.after(observe(checked, {
    next: (value) => seen.push(value),
    error: (error) => errors.push(error),
  }).unsubscribe)
  source.next(3)

  assert.deepEqual(errors, [])
  assert.deepEqual(seen, [10, 15])
})

test('a completed computed keeps its value after its last observer leaves', () => {
  const source = new Thing(1)
  const doubled = computed(() => source.value * 2)
  const dispose = observe(doubled, () => {}).unsubscribe

  source.complete()
  dispose()

  assert.equal(doubled.value, 2)
  assert.equal(doubled.isSuspended, false)
})
