import React from 'react'
import { kSuspended, observe, Thing } from '@deadbeef84/thing'
import { pipe } from '@deadbeef84/thing/util.js'

const kLoading = { status: 'loading' }

function readSnapshot(thing) {
  try {
    return { status: 'value', value: thing.value }
  } catch (e) {
    return e === kSuspended ? kLoading : { status: 'error', error: e }
  }
}

function sameSnapshot(a, b) {
  return (
    a.status === b.status &&
    Object.is(a.value, b.value) &&
    Object.is(a.error, b.error)
  )
}

// An external store for useSyncExternalStore: the thing's current state as a
// snapshot that keeps its identity until the state actually changes.
function createStore(thing) {
  let snapshot
  return {
    getSnapshot() {
      snapshot ??= readSnapshot(thing)
      return snapshot
    },
    subscribe(onChange) {
      const update = () => {
        const next = readSnapshot(thing)
        if (!snapshot || !sameSnapshot(snapshot, next)) {
          snapshot = next
          onChange()
        }
      }
      // Catch kSuspended inside the observed function, so the observer also
      // runs when the thing suspends, not only when it has a value.
      const dispose = observe(
        () => {
          try {
            return thing.value
          } catch (e) {
            if (e === kSuspended) {
              return kLoading
            }
            throw e
          }
        },
        { next: update, error: update, complete: update },
      )
      return () => {
        dispose()
        // Unsubscribed, the cached snapshot would go stale.
        snapshot = undefined
      }
    },
  }
}

// Returns { value, isLoading }. While loading, value is the last loaded value
// (also across a change of thing), so callers can keep showing it. Errors are
// thrown during render, so an error boundary can handle them.
export function useComputed(thing, suspend) {
  const store = React.useMemo(() => createStore(thing), [thing])
  const snapshot = React.useSyncExternalStore(
    store.subscribe,
    store.getSnapshot,
    store.getSnapshot,
  )
  const lastValue = React.useRef(undefined)
  const isLoading = snapshot.status === 'loading'
  const value = isLoading ? lastValue.current : snapshot.value
  React.useEffect(() => {
    if (!isLoading) {
      lastValue.current = value
    }
  }, [isLoading, value])

  if (snapshot.status === 'error') {
    throw snapshot.error
  }
  if (suspend && isLoading) {
    React.use(thing.promise)
  }
  return React.useMemo(() => ({ value, isLoading }), [value, isLoading])
}

export function useExpression(...things) {
  const deps = things.pop()
  return React.useMemo(() => pipe(...things), deps)
}

export function useThing(...args) {
  return useComputed(useExpression(...args))
}

export function useThingSuspend(...args) {
  return useComputed(useExpression(...args), true).value
}

export function useThingState(initialValue) {
  const [thing] = React.useState(() => new Thing(initialValue))
  const value = useThing(() => thing.value, [thing]).value
  return [value, thing.next.bind(thing), thing]
}

export function useValueAsThing(value) {
  const [thing] = React.useState(() => new Thing(value))
  React.useEffect(() => {
    thing.next(value)
  }, [value, thing])
  return thing
}
