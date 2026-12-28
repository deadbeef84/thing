import { test } from 'node:test'
import assert from 'node:assert/strict'
import { of } from 'rxjs'
import { Thing, computed, kSuspended, observe } from './index.ts'
import { fromRx } from './util.ts'

test('synchronous values propagate through functions and computed chains', () => {
  const source = new Thing<number>(kSuspended, (thing) => {
    thing.next(1)
    thing.next(2)
    thing.complete()
  })
  const doubled = computed(() => source.value * 2)
  const seen: unknown[] = []
  const dispose = observe(() => doubled.value + 1, {
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe
  dispose()
  assert.deepEqual(seen, [3, 5, 'done'])
})

for (const terminal of ['complete', 'error'] as const) {
  test(`synchronous ${terminal} releases the source exactly once`, () => {
    let cleanups = 0
    const error = new Error('source failed')
    const source = new Thing(kSuspended, (thing) => {
      thing.next(1)
      thing[terminal](error)
      return () => cleanups++
    })
    const seen: unknown[] = []
    const dispose = source.subscribe({
      next: (value) => seen.push(value),
      error: (error) => seen.push(error),
      complete: () => seen.push('done'),
    }).unsubscribe
    assert.equal(cleanups, 1)
    dispose()
    dispose()
    source.next(2)
    assert.equal(cleanups, 1)
    assert.deepEqual(seen, [1, terminal === 'error' ? error : 'done'])
  })
}

test('switching dependencies activates a synchronous source and releases it', () => {
  let cleanups = 0
  const enabled = new Thing(false)
  const source = new Thing(kSuspended, (thing) => {
    thing.next(1)
    thing.next(2)
    return () => cleanups++
  })
  const seen: unknown[] = []
  const dispose = observe(() => (enabled.value ? source.value : 0), (value) => {
    seen.push(value)
  }).unsubscribe
  enabled.next(true)
  enabled.next(false)
  assert.equal(cleanups, 1)
  source.next(3)
  dispose()
  assert.deepEqual(seen, [0, 1, 2, 0])
})

test('fromRx delivers every synchronous value and completion', () => {
  const seen: unknown[] = []
  const dispose = fromRx(of(1, 2, 3)).subscribe({
    next: (value) => seen.push(value),
    complete: () => seen.push('done'),
  }).unsubscribe
  dispose()
  assert.deepEqual(seen, [1, 2, 3, 'done'])
})
