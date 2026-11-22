import fp from 'lodash/fp.js'
import * as rx from 'rxjs'
import { kSuspended, observe, computed, Thing } from './index.js'


export function firstValueFrom(fnOrThing) {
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
      }
    })
  })
}

// source, ...operator
export function pipe(...fns) {
  let current
  for (const fn of fns) {
    if (!current && fn instanceof Thing) {
      current = fn
    } else {
      let prev = current
      current = prev ? computed(() => fn(prev)) : computed(fn)
    }
  }
  return current
}

// A generator can only be read once, so one reader serves every subscription
// over the thing's lifetime instead of each subscription reading separately.
export function fromAsyncGenerator(gen) {
  let observed = false
  let reading = false

  const read = async () => {
    reading = true
    try {
      while (true) {
        const { value, done } = await gen.next()
        if (done) {
          thing.complete()
          return
        }
        thing.next(value)
        if (!observed) {
          // Nobody resubscribed while this value was pending: close the
          // generator to release its resources. It cannot resume, so the
          // thing completes with this value.
          await gen.return()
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

  const thing = new Thing(kSuspended, () => {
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

export function fromPromise(promise) {
  return new Thing(kSuspended, (thing) => {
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

export function operator(fn) {
  let source
  const thing = new Thing(kSuspended, (thing) => {
    const destination = (value) => thing.next(value)
    destination.next = (value) => thing.next(value)
    destination.complete = () => thing.complete()
    destination.error = (e) => thing.error(e)
    let next = fn(destination)
    // Timed operators (e.g. lodash debounce/throttle) return a function with
    // flush() and cancel() for calls that are still pending.
    const pending = next
    if (typeof next === 'function') {
      next = {
        next,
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
    }
    const dispose = observe(source, next)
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


export function fromRx(observable) {
  return new Thing(kSuspended, (thing) => {
    const subscription = observable.subscribe(thing)
    return () => subscription.unsubscribe()
  })
}

export function toRx(observable) {
  return new rx.Observable((subscriber) => {
    return observe(() => observable.value, subscriber)
  })
}

export function transformRx(transform) {
  let output
  return (source) => {
    output ??= fromRx(transform(toRx(source)))
    return output.value
  }
}

export const throttle = (delay) => operator((dest) => fp.throttle(delay, dest))
export const debounce = (delay) => operator((dest) => fp.debounce(delay, dest))
