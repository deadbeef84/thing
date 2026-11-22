import fp from 'lodash/fp.js'
import * as rx from 'rxjs'
import { kSuspended, observe, computed, Thing } from './index.ts'
import type { Observer } from './index.ts'

// A pipe() step: receives the previous thing and computes the next value.
export type Operator<A, B> = (source: Thing<A>) => B

export function firstValueFrom<T>(fnOrThing: Thing<T> | (() => T)): Promise<T> {
  return new Promise((resolve, reject) => {
    const dispose = observe(fnOrThing, {
      next: (value) => {
        resolve(value)
        queueMicrotask(() => dispose())
      },
      error: (e) => {
        reject(e)
        queueMicrotask(() => dispose())
      },
      complete: () => {
        reject(new Error('Observable completed without emitting a value'))
        queueMicrotask(() => dispose())
      },
    })
  })
}

// source, ...operator
export function pipe<A>(source: Thing<A> | (() => A)): Thing<A>
export function pipe<A, B>(
  source: Thing<A> | (() => A),
  op1: Operator<A, B>,
): Thing<B>
export function pipe<A, B, C>(
  source: Thing<A> | (() => A),
  op1: Operator<A, B>,
  op2: Operator<B, C>,
): Thing<C>
export function pipe<A, B, C, D>(
  source: Thing<A> | (() => A),
  op1: Operator<A, B>,
  op2: Operator<B, C>,
  op3: Operator<C, D>,
): Thing<D>
export function pipe<A, B, C, D, E>(
  source: Thing<A> | (() => A),
  op1: Operator<A, B>,
  op2: Operator<B, C>,
  op3: Operator<C, D>,
  op4: Operator<D, E>,
): Thing<E>
export function pipe<A, B, C, D, E, F>(
  source: Thing<A> | (() => A),
  op1: Operator<A, B>,
  op2: Operator<B, C>,
  op3: Operator<C, D>,
  op4: Operator<D, E>,
  op5: Operator<E, F>,
): Thing<F>
export function pipe(
  ...fns: Array<Thing<any> | ((source: Thing<any>) => unknown)>
): Thing<unknown>
export function pipe(
  ...fns: Array<Thing<any> | ((source: Thing<any>) => unknown)>
): Thing<unknown> {
  let current: Thing<unknown> | undefined
  for (const fn of fns) {
    if (!current && fn instanceof Thing) {
      current = fn
    } else {
      const prev = current
      const step = fn as (source?: Thing<unknown>) => unknown
      current = prev ? computed(() => step(prev)) : computed(step)
    }
  }
  return current!
}

// A generator can only be read once, so one reader serves every subscription
// over the thing's lifetime instead of each subscription reading separately.
export function fromAsyncGenerator<T>(gen: AsyncIterator<T>): Thing<T> {
  let observed = false
  let reading = false

  const read = async () => {
    reading = true
    try {
      while (true) {
        const result = await gen.next()
        if (result.done) {
          thing.complete()
          return
        }
        thing.next(result.value)
        if (!observed) {
          // Nobody resubscribed while this value was pending: close the
          // generator to release its resources. It cannot resume, so the
          // thing completes with this value.
          await gen.return?.()
          thing.complete()
          return
        }
      }
    } catch (e) {
      thing.error(e)
    } finally {
      reading = false
    }
  }

  const thing = new Thing<T>(kSuspended, () => {
    observed = true
    if (!reading) {
      read()
    }
    return () => {
      observed = false
    }
  })
  return thing
}

export function fromPromise<T>(promise: Promise<T>): Thing<T> {
  return new Thing<T>(kSuspended, (thing) => {
    promise
      .then((value) => {
        thing.next(value)
        thing.complete()
      })
      .catch((e) => {
        thing.error(e)
      })
  })
}

// Publishes into an operator's output: call it (or .next) with a value.
export type Destination<T> = ((value: T) => void) & {
  next: (value: T) => void
  complete: () => void
  error: (e: unknown) => void
}

// Timed operators (e.g. lodash debounce/throttle) return a function with
// flush() and cancel() for calls that are still pending.
interface Pending {
  flush?: () => void
  cancel?: () => void
}

export type OperatorObserver<A> = (((value: A) => void) | Observer<A>) & Pending

export function operator<A, B>(
  fn: (destination: Destination<B>) => OperatorObserver<A>,
): Operator<A, B> {
  let source: Thing<A> | undefined
  const thing = new Thing<B>(kSuspended, (thing) => {
    const destination: Destination<B> = Object.assign(
      (value: B) => thing.next(value),
      {
        next: (value: B) => thing.next(value),
        complete: () => thing.complete(),
        error: (e: unknown) => thing.error(e),
      },
    )
    const result = fn(destination)
    const pending: Pending = result
    const observer: Observer<A> =
      typeof result === 'function'
        ? {
            next: result,
            complete: () => {
              // Deliver a pending trailing call before completing.
              pending.flush?.()
              thing.complete()
            },
            error: (e) => {
              pending.cancel?.()
              thing.error(e)
            },
          }
        : result
    const dispose = observe(source!, observer)
    return () => {
      dispose()
      // A pending call from this subscription must not publish into a later one.
      pending.cancel?.()
    }
  })
  return (source_) => {
    source = source_
    return thing.value
  }
}

export function fromRx<T>(observable: rx.Observable<T>): Thing<T> {
  return new Thing<T>(kSuspended, (thing) => {
    const subscription = observable.subscribe(thing)
    return () => subscription.unsubscribe()
  })
}

export function toRx<T>(observable: Thing<T>): rx.Observable<T> {
  return new rx.Observable<T>((subscriber) => {
    return observe(() => observable.value, subscriber)
  })
}

export function transformRx<A, B>(
  transform: (source: rx.Observable<A>) => rx.Observable<B>,
): Operator<A, B> {
  let output: Thing<B> | undefined
  return (source) => {
    output ??= fromRx(transform(toRx(source)))
    return output.value
  }
}

export const throttle = <T>(delay: number): Operator<T, T> =>
  operator<T, T>((dest) => fp.throttle(delay, dest))
export const debounce = <T>(delay: number): Operator<T, T> =>
  operator<T, T>((dest) => fp.debounce(delay, dest))
