import { test, describe } from 'node:test'
import assert from 'node:assert/strict'
import { Thing, kSuspended, observe, computed, notifyChange, reportObserved } from './index.ts'

// Helper: wait for microtasks to flush
const tick = () => new Promise<void>((r) => queueMicrotask(r))

describe('kSuspended', () => {
  test('is a symbol', () => {
    assert.equal(typeof kSuspended, 'symbol')
  })
})

describe('Thing', () => {
  describe('constructor', () => {
    test('stores initial value', () => {
      const t = new Thing(42)
      assert.equal(t._value, 42)
    })

    test('defaults to kSuspended when no value given', () => {
      const t = new Thing()
      assert.equal(t._value, kSuspended)
    })

    test('starts not completed', () => {
      const t = new Thing(1)
      assert.equal(t._completed, false)
    })
  })

  describe('.value', () => {
    test('returns the current value', () => {
      const t = new Thing(99)
      assert.equal(t.value, 99)
    })

    test('throws kSuspended when no value set', () => {
      const t = new Thing()
      assert.throws(() => t.value, (e) => e === kSuspended)
    })

    test('throws the stored error', () => {
      const t = new Thing(1)
      const err = new Error('boom')
      t.error(err)
      assert.throws(() => t.value, (e) => e === err)
    })

    test('returns value after next()', () => {
      const t = new Thing()
      t.next(7)
      assert.equal(t.value, 7)
    })
  })

  describe('.isSuspended', () => {
    test('true when no value', () => {
      assert.equal(new Thing().isSuspended, true)
    })

    test('false when value is present', () => {
      assert.equal(new Thing(0).isSuspended, false)
    })

    test('false for falsy values like null and false', () => {
      assert.equal(new Thing(null).isSuspended, false)
      assert.equal(new Thing(false).isSuspended, false)
    })

    test('rethrows non-kSuspended errors', () => {
      const t = new Thing(1)
      t.error(new Error('real error'))
      assert.throws(() => t.isSuspended, /real error/)
    })
  })

  describe('sync values', () => {
    test('single value', () => {
      const seen: unknown[] = []
      const t = new Thing(1)
      const dispose = t.subscribe({
        next: (v) => seen.push(v),
        error: (e) => seen.push(e),
        complete: () => seen.push('done'),
      }).unsubscribe
      dispose()
      assert.deepEqual(seen, [1])
    })

    test('multiple values', () => {
      const seen: unknown[] = []
      const t = new Thing(kSuspended, (thing) => {
        thing.next(1)
        thing.next(2)
      })
      const dispose = t.subscribe({
        next: (v) => seen.push(v),
        error: (e) => seen.push(e),
        complete: () => seen.push('done'),
      }).unsubscribe
      dispose()
      assert.deepEqual(seen, [1, 2])
    })

    test('multiple values with complete', () => {
      const seen: unknown[] = []
      const t = new Thing(kSuspended, (thing) => {
        thing.next(1)
        thing.next(2)
        thing.complete()
      })
      const dispose = t.subscribe({
        next: (v) => seen.push(v),
        error: (e) => seen.push(e),
        complete: () => seen.push('done'),
      }).unsubscribe
      dispose()
      assert.deepEqual(seen, [1, 2, 'done'])
    })

    test('error', () => {
      const seen: unknown[] = []
      const e = new Error('test error')
      const t = new Thing(kSuspended, (thing) => {
        thing.next(1)
        thing.next(2)
        thing.error(e)
      })
      const dispose = t.subscribe({
        next: (v) => seen.push(v),
        error: (e) => seen.push(e),
        complete: () => seen.push('done'),
      }).unsubscribe
      dispose()
      assert.deepEqual(seen, [1, 2, e])
    })

    // Should the initial value be seen?
    // test('multiple values with initial value', () => {
    //   const seen = []
    //   const t = new Thing(1, (thing) => {
    //     thing.next(2)
    //     thing.next(3)
    //     thing.complete()
    //   })
    //   const dispose = t.subscribe({
    //     next: (v) => seen.push(v),
    //     error: (e) => seen.push(e),
    //     complete: () => seen.push('done'),
    //   })
    //   dispose()
    //   assert.deepEqual(seen, [1, 2, 3, 'done'])
    // })
  })


  describe('.next()', () => {
    test('updates the value', () => {
      const t = new Thing(1)
      t.next(2)
      assert.equal(t.value, 2)
    })

    test('notifies observers', () => {
      const t = new Thing(1)
      const seen: unknown[] = []
      const dispose = observe(t, { next: (v) => seen.push(v) }).unsubscribe
      t.next(2)
      t.next(3)
      dispose()
      assert.deepEqual(seen, [1, 2, 3])
    })
  })

  describe('.update()', () => {
    test('applies transform function to current value', () => {
      const t = new Thing(10)
      t.update((v) => (v as number) + 5)
      assert.equal(t.value, 15)
    })
  })

  describe('.complete()', () => {
    test('marks thing as completed', () => {
      const t = new Thing(1)
      t.complete()
      assert.equal(t._completed, true)
    })

    test('notifies observers with complete', () => {
      const t = new Thing(1)
      let completed = false
      const dispose = observe(t, { next: () => {}, complete: () => { completed = true } }).unsubscribe
      t.complete()
      dispose()
      assert.equal(completed, true)
    })

    test('value no longer tracked after complete (reportObserved skipped)', () => {
      const t = new Thing(1)
      t.complete()
      // After complete, .value does not call reportObserved — just returns value
      assert.equal(t.value, 1)
    })
  })

  describe('.error()', () => {
    test('stores the error', () => {
      const t = new Thing(1)
      const err = new Error('fail')
      t.error(err)
      assert.equal(t._error, err)
    })

    test('causes .value to throw', () => {
      const t = new Thing(1)
      const err = new Error('fail')
      t.error(err)
      assert.throws(() => t.value, (e) => e === err)
    })

    test('notifies observers with error callback', () => {
      const t = new Thing(1)
      let caught
      const dispose = observe(t, { next: () => {}, error: (e) => { caught = e } }).unsubscribe
      const err = new Error('oops')
      t.error(err)
      dispose()
      assert.equal(caught, err)
    })
  })

  describe('.promise', () => {
    test('resolves with value when already set', async () => {
      const t = new Thing(42)
      const v = await t.promise
      assert.equal(v, 42)
    })

    test('resolves when value is set later', async () => {
      const t = new Thing()
      setTimeout(() => t.next(99), 0)
      const v = await t.promise
      assert.equal(v, 99)
    })

    test('rejects on error', async () => {
      const t = new Thing()
      const err = new Error('async fail')
      setTimeout(() => t.error(err), 0)
      await assert.rejects(() => t.promise, (e) => e === err)
    })

    test('returns the same promise on multiple accesses', () => {
      const t = new Thing(1)
      assert.equal(t.promise, t.promise)
    })
  })

  describe('await (then)', () => {
    test('thing is awaitable', async () => {
      const t = new Thing(123)
      const v = await t
      assert.equal(v, 123)
    })

    test('await resolves when value set asynchronously', async () => {
      const t = new Thing()
      queueMicrotask(() => t.next(7))
      const v = await t
      assert.equal(v, 7)
    })
  })

  describe('.subscribe()', () => {
    test('is shorthand for observe(thing, observer)', () => {
      const t = new Thing(1)
      const seen: unknown[] = []
      const dispose = t.subscribe({ next: (v) => seen.push(v) }).unsubscribe
      t.next(2)
      dispose()
      assert.deepEqual(seen, [1, 2])
    })
  })

  describe('[Symbol.asyncIterator]', () => {
    // flush: runs after all pending microtasks (safe to send next value after this)
    const flush = () => new Promise((r) => setImmediate(r))

    test('yields buffered value (value arrives before iter.next)', async () => {
      const t = new Thing()
      const iter = t[Symbol.asyncIterator]()
      t.next(42) // stored in single-slot buffer (saved)
      const r = await iter.next()
      assert.deepEqual(r, { value: 42, done: false })
      await iter.return()
    })

    test('yields deferred value (iter.next called before value)', async () => {
      const t = new Thing()
      const iter = t[Symbol.asyncIterator]()
      const p = iter.next() // creates deferred promise
      t.next(99) // resolves the deferred
      assert.deepEqual(await p, { value: 99, done: false })
      await iter.return()
    })

    test('signals completion with done:true', async () => {
      const t = new Thing()
      const iter = t[Symbol.asyncIterator]()
      const p = iter.next() // creates deferred
      t.complete() // resolves deferred with done:true
      const r = await p
      assert.equal(r.done, true)
    })

    test('rejects on error', async () => {
      const t = new Thing()
      const iter = t[Symbol.asyncIterator]()
      const err = new Error('iter error')
      const p = iter.next() // creates deferred
      t.error(err) // rejects the deferred
      await assert.rejects(() => p, (e) => e === err)
    })

    test('return() disposes and signals done', async () => {
      const t = new Thing(1)
      const iter = t[Symbol.asyncIterator]()
      await iter.next() // consume buffered initial value
      const done = await iter.return()
      assert.equal(done.done, true)
    })

    test('for-await-of with async value delivery and completion', async () => {
      const t = new Thing()
      const collected: unknown[] = []

      const loop = (async () => {
        for await (const v of t) {
          collected.push(v)
        }
      })()

      // Use setImmediate to flush all pending microtasks between sends so the
      // consumer has a chance to advance before the next value arrives. The
      // iterator has only a single-slot buffer, so synchronous sends would
      // overwrite each other.
      await flush()
      t.next(1)
      await flush()
      t.next(2)
      await flush()
      t.complete()

      await loop
      assert.deepEqual(collected, [1, 2])
    })
  })
})

describe('observe', () => {
  describe('with notifySuspended', () => {
    test('notifies an initial suspension, values, and later suspensions', () => {
      const t = new Thing<number>()
      const seen: Array<number | typeof kSuspended> = []
      const dispose = observe(t, (v) => seen.push(v), { notifySuspended: true }).unsubscribe
      t.next(1)
      t.next(kSuspended)
      t.next(2)
      dispose()
      assert.deepEqual(seen, [kSuspended, 1, kSuspended, 2])
    })

    test('notifies a suspension once while it lasts', () => {
      const a = new Thing<number>()
      const b = new Thing<number>()
      const seen: unknown[] = []
      const dispose = observe(() => a.value + b.value, (v) => seen.push(v), {
        notifySuspended: true,
      }).unsubscribe
      a.next(1)
      b.next(2)
      dispose()
      assert.deepEqual(seen, [kSuspended, 3])
    })

    test('notifies when a computed suspends', () => {
      const a = new Thing(1)
      const doubled = computed(() => a.value * 2)
      const seen: unknown[] = []
      const dispose = observe(doubled, { next: (v) => seen.push(v) }, {
        notifySuspended: true,
      }).unsubscribe
      a.next(kSuspended)
      a.next(2)
      dispose()
      assert.deepEqual(seen, [2, kSuspended, 4])
    })

    test('redelivers an unchanged value after a suspension', () => {
      const a = new Thing(1)
      const gate = new Thing<boolean>(true)
      const seen: unknown[] = []
      const dispose = observe(
        () => {
          if (!gate.value) throw kSuspended
          return a.value
        },
        (v) => seen.push(v),
        { notifySuspended: true },
      ).unsubscribe
      gate.next(false)
      gate.next(true)
      dispose()
      assert.deepEqual(seen, [1, kSuspended, 1])
    })

    test('is off by default', () => {
      const t = new Thing(1)
      const seen: unknown[] = []
      const dispose = observe(t, (v) => seen.push(v)).unsubscribe
      t.next(kSuspended)
      t.next(2)
      dispose()
      assert.deepEqual(seen, [1, 2])
    })

    test('is accepted by subscribe', () => {
      const t = new Thing<number>()
      const seen: Array<number | typeof kSuspended> = []
      const dispose = t.subscribe((v) => seen.push(v), { notifySuspended: true }).unsubscribe
      t.next(1)
      t.next(kSuspended)
      dispose()
      assert.deepEqual(seen, [kSuspended, 1, kSuspended])
    })

    test('types next as receiving kSuspended only with the flag', () => {
      const t = new Thing(1)
      // @ts-expect-error: without the flag next only receives values
      observe(t, (v: typeof kSuspended) => v).unsubscribe()
      observe(t, (v: number | typeof kSuspended) => v, { notifySuspended: true }).unsubscribe()
      // @ts-expect-error: without the flag next only receives values
      t.subscribe((v: typeof kSuspended) => v).unsubscribe()
      t.subscribe((v: number | typeof kSuspended) => v, { notifySuspended: true }).unsubscribe()
    })
  })

  describe('with a Thing', () => {
    test('calls next immediately with current value', () => {
      const t = new Thing(5)
      const seen: unknown[] = []
      const dispose = observe(t, { next: (v) => seen.push(v) }).unsubscribe
      dispose()
      assert.deepEqual(seen, [5])
    })

    test('does not call next when Thing is suspended', () => {
      const t = new Thing()
      const seen: unknown[] = []
      const dispose = observe(t, { next: (v) => seen.push(v) }).unsubscribe
      dispose()
      assert.deepEqual(seen, [])
    })

    test('calls next on each update', () => {
      const t = new Thing(1)
      const seen: unknown[] = []
      const dispose = observe(t, { next: (v) => seen.push(v) }).unsubscribe
      t.next(2)
      t.next(3)
      dispose()
      assert.deepEqual(seen, [1, 2, 3])
    })

    test('calls error callback on thing.error()', () => {
      const t = new Thing(1)
      let caught
      const dispose = observe(t, { next: () => {}, error: (e) => { caught = e } }).unsubscribe
      const err = new Error('test')
      t.error(err)
      dispose()
      assert.equal(caught, err)
    })

    test('calls complete callback on thing.complete()', () => {
      const t = new Thing(1)
      let done = false
      const dispose = observe(t, { next: () => {}, complete: () => { done = true } }).unsubscribe
      t.complete()
      dispose()
      assert.equal(done, true)
    })

    test('disposer stops notifications', () => {
      const t = new Thing(1)
      const seen: unknown[] = []
      const dispose = observe(t, { next: (v) => seen.push(v) }).unsubscribe
      t.next(2)
      dispose()
      t.next(3)
      assert.deepEqual(seen, [1, 2])
    })
  })

  describe('with a function', () => {
    test('runs immediately and tracks dependencies', () => {
      const t = new Thing(10)
      const seen: unknown[] = []
      const dispose = observe(() => t.value, { next: (v) => seen.push(v) }).unsubscribe
      dispose()
      assert.deepEqual(seen, [10])
    })

    test('re-runs when tracked dependency changes', () => {
      const t = new Thing(1)
      const seen: unknown[] = []
      const dispose = observe(() => t.value * 2, { next: (v) => seen.push(v) }).unsubscribe
      t.next(2)
      t.next(3)
      dispose()
      assert.deepEqual(seen, [2, 4, 6])
    })

    test('calls complete when function has no tracked dependencies', () => {
      let done = false
      const seen: unknown[] = []
      const dispose = observe(() => 42, { next: (v) => seen.push(v), complete: () => { done = true } }).unsubscribe
      dispose()
      assert.deepEqual(seen, [42])
      assert.equal(done, true)
    })

    test('calls error when function throws a non-kSuspended error', () => {
      const t = new Thing(1)
      const err = new Error('fn error')
      let caught
      const dispose = observe(
        () => { throw err },
        { error: (e) => { caught = e } }
      ).unsubscribe
      // the initial run triggers the error
      dispose()
      assert.equal(caught, err)
    })

    test('does not call next when function throws kSuspended', () => {
      const t = new Thing()
      const seen: unknown[] = []
      const dispose = observe(() => t.value, { next: (v) => seen.push(v) }).unsubscribe
      dispose()
      assert.deepEqual(seen, [])
    })

    test('function shorthand: observer can be a function', () => {
      const t = new Thing(5)
      const seen: unknown[] = []
      const dispose = observe(t, (v) => seen.push(v)).unsubscribe
      t.next(6)
      dispose()
      assert.deepEqual(seen, [5, 6])
    })

    test('tracks multiple dependencies', () => {
      const a = new Thing(1)
      const b = new Thing(2)
      const seen: unknown[] = []
      const dispose = observe(() => a.value + b.value, { next: (v) => seen.push(v) }).unsubscribe
      a.next(10)
      b.next(20)
      dispose()
      assert.deepEqual(seen, [3, 12, 30])
    })

    test('calls complete when dependencies have completed', () => {
      const a = new Thing(1)
      const b = new Thing(2)
      let done = false
      const seen: unknown[] = []
      const dispose = observe(() => a.value + b.value, { next: (v) => seen.push(v), complete: () => { done = true } }).unsubscribe
      a.complete()
      b.complete()
      dispose()
      assert.deepEqual(seen, [3])
      assert.equal(done, true)
    })
  })
})

describe('computed', () => {
  test('returns a Thing', () => {
    const c = computed(() => 1 + 1)
    assert.ok(c instanceof Thing)
  })

  test('computes on demand when unobserved', () => {
    const c = computed(() => 6 * 7)
    assert.equal(c.value, 42)
    assert.equal(c.isSuspended, false)
  })

  test('has the derived value once observed', () => {
    const c = computed(() => 6 * 7)
    let value
    const dispose = observe(() => {
      value = c.value
    }, () => {}).unsubscribe
    dispose()
    assert.equal(value, 42)
  })

  test('updates when observed dependency changes', () => {
    const t = new Thing(2)
    const c = computed(() => t.value * 3)
    const seen: unknown[] = []
    const dispose = observe(c, { next: (v) => seen.push(v) }).unsubscribe
    t.next(4)
    t.next(5)
    dispose()
    assert.deepEqual(seen, [6, 12, 15])
  })

  test('is suspended when dependency is suspended', () => {
    const t = new Thing<number>()
    const c = computed(() => t.value + 1)
    assert.equal(c.isSuspended, true)
  })

  test('becomes available when suspended dependency gets a value', () => {
    const t = new Thing<number>()
    const c = computed(() => t.value + 1)
    const seen: unknown[] = []
    const dispose = observe(c, { next: (v) => seen.push(v) }).unsubscribe
    t.next(9)
    dispose()
    assert.deepEqual(seen, [10])
  })

  test('chains: computed depending on computed', () => {
    const t = new Thing(1)
    const double = computed(() => t.value * 2)
    const quad = computed(() => double.value * 2)
    const seen: unknown[] = []
    const dispose = observe(quad, { next: (v) => seen.push(v) }).unsubscribe
    t.next(3)
    dispose()
    assert.deepEqual(seen, [4, 12])
  })
})

describe('onBecomeObserved / onBecomeUnobserved', () => {
  test('onBecomeObserved is called when first observer attaches', () => {
    let became = false
    const t = new Thing(kSuspended, () => { became = true })
    assert.equal(became, false)
    const dispose = observe(t, { next: () => {} }).unsubscribe
    assert.equal(became, true)
    dispose()
  })

  test('onBecomeUnobserved is called when last observer disposes', () => {
    let unobserved = false
    const t = new Thing(kSuspended, () => () => { unobserved = true })
    const dispose = observe(t, { next: () => {} }).unsubscribe
    assert.equal(unobserved, false)
    dispose()
    assert.equal(unobserved, true)
  })

  test('onBecomeObserved not called again for a second observer', () => {
    let callCount = 0
    const t = new Thing(1, () => { callCount++ })
    const d1 = observe(t, { next: () => {} }).unsubscribe
    const d2 = observe(t, { next: () => {} }).unsubscribe
    assert.equal(callCount, 1)
    d1()
    d2()
  })

  test('onBecomeUnobserved not called until all observers are gone', () => {
    let unobservedCount = 0
    const t = new Thing(1, () => () => { unobservedCount++ })
    const d1 = observe(t, { next: () => {} }).unsubscribe
    const d2 = observe(t, { next: () => {} }).unsubscribe
    d1()
    assert.equal(unobservedCount, 0)
    d2()
    assert.equal(unobservedCount, 1)
  })
})

describe('notifyChange', () => {
  test('notifies all listeners tracking the thing', () => {
    const t = { value: 1 }
    const seen: unknown[] = []
    const dispose = observe(() => {
      reportObserved(t)
      return t.value
    }, { next: (v) => seen.push(v) }).unsubscribe
    t.value = 99
    notifyChange(t)
    dispose()
    assert.deepEqual(seen, [1, 99])
  })
})

describe('reportObserved', () => {
  test('does nothing when called outside an observe context', () => {
    const t = new Thing(1)
    // Should not throw, just no-op
    reportObserved(t)
  })
})

describe('error values', () => {
  test('a falsy error propagates through a computed', () => {
    const source = new Thing(1)
    const doubled = computed(() => source.value * 2)
    const seen: unknown[] = []
    const dispose = observe(doubled, {
      next: (v) => seen.push(['next', v]),
      error: (e) => seen.push(['error', e]),
    }).unsubscribe
    source.error(undefined)
    dispose()
    assert.deepEqual(seen, [['next', 2], ['error', undefined]])
  })

  test('reading a thing with a falsy error throws it', () => {
    const t = new Thing(1)
    t.error(0)
    assert.throws(() => t.value, (e) => e === 0)
  })
})

describe('activation failures', () => {
  test('a source failing to start on the first run reaches observer.error', () => {
    const failure = new Error('activation failed')
    const source = new Thing(kSuspended, () => { throw failure })
    const errors: unknown[] = []
    assert.doesNotThrow(() => observe(source, { error: (e) => errors.push(e) }))
    assert.deepEqual(errors, [failure])
  })

  test('other sources still start when one fails to start', () => {
    let started = false
    const failing = new Thing(kSuspended, () => { throw new Error('failed') })
    const other = new Thing(1, () => { started = true })
    observe(() => [failing.isSuspended, other.value], { error: () => {} })
    assert.equal(started, true)
  })
})

describe('async iterator protocol', () => {
  test('concurrent reads receive values in order', async () => {
    const t = new Thing()
    const iter = t[Symbol.asyncIterator]()
    const first = iter.next()
    const second = iter.next()
    t.next(1)
    t.next(2)
    assert.deepEqual(await first, { value: 1, done: false })
    assert.deepEqual(await second, { value: 2, done: false })
    await iter.return()
  })

  test('reads after a delivered error are done', async () => {
    const t = new Thing()
    const iter = t[Symbol.asyncIterator]()
    const failure = new Error('failed')
    t.error(failure)
    await assert.rejects(iter.next(), (e) => e === failure)
    assert.deepEqual(await iter.next(), { value: undefined, done: true })
  })

  test('return settles every outstanding read', async () => {
    const t = new Thing()
    const iter = t[Symbol.asyncIterator]()
    const reads = [iter.next(), iter.next()]
    await iter.return()
    assert.deepEqual(await Promise.all(reads), [
      { value: undefined, done: true },
      { value: undefined, done: true },
    ])
  })
})
