import React from 'react'
import type { DependencyList } from 'react'
import { kSuspended, observe, Thing } from '@deadbeef84/thing'
import { pipe } from '@deadbeef84/thing/util.ts'
import type { Operator } from '@deadbeef84/thing/util.ts'

interface Snapshot<T> {
  status: 'loading' | 'value' | 'error'
  value?: T
  error?: unknown
}

export interface ComputedState<T> {
  value: T | undefined
  isLoading: boolean
}

type Source<A> = Thing<A> | (() => A)

const kLoading: Snapshot<never> = { status: 'loading' }

function readSnapshot<T>(thing: Thing<T>): Snapshot<T> {
  try {
    return { status: 'value', value: thing.value }
  } catch (e) {
    return e === kSuspended ? kLoading : { status: 'error', error: e }
  }
}

function sameSnapshot<T>(a: Snapshot<T>, b: Snapshot<T>): boolean {
  return (
    a.status === b.status &&
    Object.is(a.value, b.value) &&
    Object.is(a.error, b.error)
  )
}

// An external store for useSyncExternalStore: the thing's current state as a
// snapshot that keeps its identity until the state actually changes.
function createStore<T>(thing: Thing<T>) {
  let snapshot: Snapshot<T> | undefined
  return {
    getSnapshot(): Snapshot<T> {
      snapshot ??= readSnapshot(thing)
      return snapshot
    },
    subscribe(onChange: () => void): () => void {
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
export function useComputed<T>(
  thing: Thing<T>,
  suspend?: boolean,
): ComputedState<T> {
  const store = React.useMemo(() => createStore(thing), [thing])
  const snapshot = React.useSyncExternalStore(
    store.subscribe,
    store.getSnapshot,
    store.getSnapshot,
  )
  const lastValue = React.useRef<T | undefined>(undefined)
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

// pipe() with any number of steps, for the variadic hooks below.
const pipeSteps: (
  ...steps: Array<Thing<any> | ((source: Thing<any>) => unknown)>
) => Thing<unknown> = pipe

// pipe(...steps), memoized on deps (the last argument).
export function useExpression<A>(
  source: Source<A>,
  deps: DependencyList,
): Thing<A>
export function useExpression<A, B>(
  source: Source<A>,
  op1: Operator<A, B>,
  deps: DependencyList,
): Thing<B>
export function useExpression<A, B, C>(
  source: Source<A>,
  op1: Operator<A, B>,
  op2: Operator<B, C>,
  deps: DependencyList,
): Thing<C>
export function useExpression<A, B, C, D>(
  source: Source<A>,
  op1: Operator<A, B>,
  op2: Operator<B, C>,
  op3: Operator<C, D>,
  deps: DependencyList,
): Thing<D>
export function useExpression(...args: unknown[]): Thing<unknown>
export function useExpression(...args: unknown[]): Thing<unknown> {
  const deps = args.pop() as DependencyList
  const steps = args as Parameters<typeof pipeSteps>
  return React.useMemo(() => pipeSteps(...steps), deps)
}

export function useThing<A>(
  source: Source<A>,
  deps: DependencyList,
): ComputedState<A>
export function useThing<A, B>(
  source: Source<A>,
  op1: Operator<A, B>,
  deps: DependencyList,
): ComputedState<B>
export function useThing<A, B, C>(
  source: Source<A>,
  op1: Operator<A, B>,
  op2: Operator<B, C>,
  deps: DependencyList,
): ComputedState<C>
export function useThing<A, B, C, D>(
  source: Source<A>,
  op1: Operator<A, B>,
  op2: Operator<B, C>,
  op3: Operator<C, D>,
  deps: DependencyList,
): ComputedState<D>
export function useThing(...args: unknown[]): ComputedState<unknown>
export function useThing(...args: unknown[]): ComputedState<unknown> {
  return useComputed(useExpression(...args))
}

export function useThingSuspend<A>(
  source: Source<A>,
  deps: DependencyList,
): A | undefined
export function useThingSuspend<A, B>(
  source: Source<A>,
  op1: Operator<A, B>,
  deps: DependencyList,
): B | undefined
export function useThingSuspend<A, B, C>(
  source: Source<A>,
  op1: Operator<A, B>,
  op2: Operator<B, C>,
  deps: DependencyList,
): C | undefined
export function useThingSuspend<A, B, C, D>(
  source: Source<A>,
  op1: Operator<A, B>,
  op2: Operator<B, C>,
  op3: Operator<C, D>,
  deps: DependencyList,
): D | undefined
export function useThingSuspend(...args: unknown[]): unknown
export function useThingSuspend(...args: unknown[]): unknown {
  return useComputed(useExpression(...args), true).value
}

export function useThingState<T>(
  initialValue: T,
): [T | undefined, (value: T) => void, Thing<T>] {
  const [thing] = React.useState(() => new Thing(initialValue))
  const value = useThing(() => thing.value, [thing]).value
  return [value, thing.next.bind(thing), thing]
}

export function useValueAsThing<T>(value: T): Thing<T> {
  const [thing] = React.useState(() => new Thing(value))
  React.useEffect(() => {
    thing.next(value)
  }, [value, thing])
  return thing
}
