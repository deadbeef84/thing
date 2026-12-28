import fp from 'lodash/fp.js'
import type { DebouncedFunc } from 'lodash'
import * as rx from 'rxjs'
import { kSuspended, observe, computed, Thing } from './index.ts'
import type { Observer } from './index.ts'

// A pipe() step: receives the previous thing and computes the next value.
export type Operator<A, B> = (source: Thing<A>) => B

export function firstValueFrom<T>(fnOrThing: Thing<T> | (() => T)): Promise<T> {
  return new Promise((resolve, reject) => {
    const subscription = observe(fnOrThing, {
      next: (value) => {
        resolve(value)
        queueMicrotask(() => subscription.unsubscribe())
      },
      error: (e) => {
        reject(e)
        queueMicrotask(() => subscription.unsubscribe())
      },
      complete: () => {
        reject(new Error('Observable completed without emitting a value'))
        queueMicrotask(() => subscription.unsubscribe())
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
// It closes when the output terminates or loses its last observer, and later
// calls are ignored, so a stale subscription cannot publish into a new one.
export type Destination<T> = ((value: T) => void) & {
  next: (value: T) => void
  complete: () => void
  error: (e: unknown) => void
}

// Receives the source's notifications: a next function or an observer.
// Missing complete/error handlers forward to the destination. Implement
// [Symbol.dispose] to release resources (timers, subscriptions); it runs once
// when the destination closes.
export type OperatorObserver<A> = (((value: A) => void) | Observer<A>) &
  Partial<Disposable>

export function operator<A, B>(
  fn: (destination: Destination<B>) => OperatorObserver<A>,
): Operator<A, B> {
  let source: Thing<A> | undefined
  const thing = new Thing<B>(kSuspended, (thing) => {
    let result: OperatorObserver<A> | undefined
    let closed = false
    const close = () => {
      if (!closed) {
        closed = true
        result?.[Symbol.dispose]?.()
      }
    }

    const next = (value: B) => {
      if (!closed) {
        thing.next(value)
      }
    }
    const destination: Destination<B> = Object.assign(next, {
      next,
      complete: () => {
        if (!closed) {
          thing.complete()
          close()
        }
      },
      error: (e: unknown) => {
        if (!closed) {
          thing.error(e)
          close()
        }
      },
    })

    result = fn(destination)
    if (closed) {
      // fn terminated the output before returning its observer.
      result[Symbol.dispose]?.()
      return
    }

    const observer: Observer<A> =
      typeof result === 'function' ? { next: result } : result
    const subscription = observe(source!, {
      next: (value) => observer.next?.(value),
      complete: () =>
        observer.complete ? observer.complete() : destination.complete(),
      error: (e) => (observer.error ? observer.error(e) : destination.error(e)),
    })
    return () => {
      subscription.unsubscribe()
      close()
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

// Rate limits with a lodash throttle/debounce: a pending trailing value is
// delivered before completion and dropped on disposal.
function rateLimit<T>(
  limit: (delay: number, fn: (value: T) => void) => DebouncedFunc<(value: T) => void>,
  delay: number,
): Operator<T, T> {
  return operator<T, T>((destination) => {
    const limited = limit(delay, destination)
    return {
      next: limited,
      complete: () => {
        limited.flush()
        destination.complete()
      },
      [Symbol.dispose]: () => limited.cancel(),
    }
  })
}

export const throttle = <T>(delay: number): Operator<T, T> =>
  rateLimit<T>(fp.throttle, delay)
export const debounce = <T>(delay: number): Operator<T, T> =>
  rateLimit<T>(fp.debounce, delay)
