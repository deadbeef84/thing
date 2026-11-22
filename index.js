let tracked
const listeners = new Set()
const refCounts = new Map()
const computations = new Map()
const pendingComputations = new Set()
const pendingObservers = new Set()
let flushing = false
let batchDepth = 0

// Runs fn as a single batch: observers are notified once, after the outermost
// action exits, and only see the final state. Reads inside fn are untracked,
// so calling an action from an observer does not subscribe it to those reads.
export function action(fn) {
  const prevTracked = tracked
  tracked = undefined
  ++batchDepth
  try {
    return fn()
  } finally {
    tracked = prevTracked
    if (--batchDepth === 0) {
      flushPending()
    }
  }
}

function refreshComputation(listener, visited) {
  if (!listener || !pendingComputations.size || visited?.has(listener)) {
    return
  }

  visited ??= new Set()
  visited.add(listener)
  // Follow dependencies even when this computation is not pending yet: an
  // upstream computation may still need to publish its updated value.
  for (const thing of listener.tracked) {
    refreshComputation(computations.get(thing), visited)
  }
  if (pendingComputations.delete(listener)) {
    listener.callback()
  }
}

function flushPending() {
  if (flushing || batchDepth > 0) {
    return
  }

  flushing = true
  let failed = false
  let error
  try {
    while (pendingComputations.size || pendingObservers.size) {
      try {
        if (pendingComputations.size) {
          refreshComputation(pendingComputations.values().next().value)
        } else {
          const listener = pendingObservers.values().next().value
          pendingObservers.delete(listener)
          listener.callback()
        }
      } catch (e) {
        // One throwing consumer must not leave the rest of the graph stale.
        if (!failed) {
          failed = true
          error = e
        }
      }
    }
  } finally {
    flushing = false
  }
  if (failed) {
    throw error
  }
}

// valueChanged is false for notifications that only change a thing's terminal
// state (complete/error), so observers can tell whether they have a new value.
export function notifyChange(thing, valueChanged = true) {
  listeners.forEach((listener) => {
    if (listener.tracked.has(thing)) {
      const pending = listener.computedThing
        ? pendingComputations
        : pendingObservers
      pending.add(listener)
      listener.valueChanged ||= valueChanged
    }
  })
  flushPending()
}

export function reportObserved(thing, onBecomeObserved) {
  if (!tracked || tracked.things.has(thing)) {
    return
  }

  tracked.things.add(thing)

  let ref = refCounts.get(thing)
  if (!ref) {
    ref = {
      count: 1,
      onBecomeUnobserved: null,
    }
    refCounts.set(thing, ref)
    // Start sources only after the listener has registered its dependencies.
    tracked.activate.push(() => {
      if (ref.count === 0) {
        return
      }
      ref.onBecomeUnobserved = onBecomeObserved?.call(thing, thing)
      // A synchronous source may finish before returning its cleanup function.
      if (ref.count === 0) {
        ref.onBecomeUnobserved?.()
      }
    })
  } else {
    ++ref.count
  }
}

function releaseObserved(things) {
  for (const thing of things) {
    const ref = refCounts.get(thing)
    if (--ref.count === 0) {
      refCounts.delete(thing)
      ref.onBecomeUnobserved?.()
    }
  }
}

export const kSuspended = Symbol('suspended')

export class Thing {
  _value
  _error
  // Tracked separately from _error, since any value (even undefined) can be
  // an error.
  _failed = false
  _completed = false

  constructor(value = kSuspended, onBecomeObserved) {
    this._value = value
    this.onBecomeObserved = onBecomeObserved
  }

  next(value) {
    this._value = value
    notifyChange(this)
  }

  complete() {
    this._completed = true
    notifyChange(this, false)
  }

  error(e) {
    this._error = e
    this._failed = true
    notifyChange(this, false)
  }

  get value() {
    // An unobserved computed has no up-to-date cached value, so evaluate it
    // directly. Reads inside an observation go through activation instead.
    if (
      this._compute &&
      !tracked &&
      !computations.has(this) &&
      !this._completed &&
      !this._failed
    ) {
      return this._compute()
    }
    // A computation can start reading a new dependency during an update.
    refreshComputation(computations.get(this))
    if (!this._completed && !this._failed) {
      reportObserved(this, this.onBecomeObserved)
    }
    if (this._failed) {
      throw this._error
    }
    if (this._value === kSuspended) {
      throw kSuspended
    }
    return this._value
  }

  update(fn) {
    this.next(fn(this._value))
  }

  get isSuspended() {
    try {
      this.value
      return false
    } catch (e) {
      if (e === kSuspended) {
        return true
      }
      throw e
    }
  }

  get promise() {
    this._promise ??= new Promise((resolve, reject) => {
      let disposer = observe(() => this.value, {
        next: (value) => {
          resolve(value)
          queueMicrotask(() => disposer())
        },
        error: reject,
        complete: resolve,
      })
    })
    return this._promise
  }

  // Make this Promise-like so it can be awaited in async functions
  then(onFulfilled, onRejected) {
    return this.promise.then(onFulfilled, onRejected)
  }

  subscribe(observer) {
    return observe(this, observer)
  }

  [Symbol.asyncIterator]() {
    const kDone = { value: undefined, done: true }
    // Results produced but not yet read, and reads waiting for a result.
    const buffered = []
    const waiting = []
    // Once the final result (completion or error) has been read, or return()
    // was called, every later read is done.
    let finished = false

    const settle = (result) => {
      if (result.done) {
        finished = true
      }
      return result.error ? Promise.reject(result.value) : Promise.resolve(result)
    }
    const push = (result) => {
      if (waiting.length > 0) {
        const read = waiting.shift()
        settle(result).then(read.resolve, read.reject)
      } else {
        buffered.push(result)
      }
    }

    const dispose = observe(this, {
      next: (value) => push({ value, done: false }),
      error: (e) => push({ value: e, done: true, error: true }),
      complete: () => push(kDone),
    })
    return {
      next: () => {
        if (buffered.length > 0) {
          return settle(buffered.shift())
        }
        if (finished) {
          return Promise.resolve(kDone)
        }
        const read = Promise.withResolvers()
        waiting.push(read)
        return read.promise
      },
      return: () => {
        dispose()
        finished = true
        buffered.length = 0
        for (const read of waiting.splice(0)) {
          read.resolve(kDone)
        }
        return Promise.resolve(kDone)
      },
    }
  }
}

export function observe(fnOrThing, observer) {
  return createObservation(fnOrThing, observer)
}

function createObservation(fnOrThing, observer, computedThing) {
  if (typeof observer === 'function') {
    observer = {
      next: observer,
      error: (e) => {
        throw e
      },
    }
  }

  let disposed = false
  let revision = 0
  const listener = {
    computedThing,
    tracked: new Set(),
    valueChanged: false,
    callback: () => {
      if (disposed) {
        return
      }
      const valueChanged = listener.valueChanged
      listener.valueChanged = false
      const currentRevision = ++revision
      const oldTrackedValue = tracked
      const context = { things: new Set(), activate: [] }

      tracked = context
      let result = kSuspended
      let failed = false
      let error
      try {
        result = fnOrThing instanceof Thing ? fnOrThing.value : fnOrThing()
      } catch (e) {
        if (e !== kSuspended) {
          failed = true
          error = e
        }
      } finally {
        tracked = oldTrackedValue
      }

      // Decrease ref counts for things that are no longer tracked
      const prevTracked = listener.tracked
      listener.tracked = context.things
      releaseObserved(prevTracked)

      if (failed) {
        disposer()
        observer.error?.(error)
        return
      }

      let activationFailed = false
      let activationError
      for (const activate of context.activate) {
        // Synchronous sources must be able to deliver each value independently,
        // including when they are activated by an observation already flushing.
        const wasFlushing = flushing
        flushing = false
        try {
          activate()
        } catch (e) {
          // Keep activating the rest: other observers may already share them.
          if (!activationFailed) {
            activationFailed = true
            activationError = e
          }
        } finally {
          flushing = wasFlushing
        }
      }
      // A source that fails to start fails this observation, like a throwing
      // fn. Disposing releases its references so a later subscriber can retry.
      if (activationFailed && !disposed) {
        disposer()
        observer.error?.(activationError)
        return
      }
      // Source activation can synchronously rerun or dispose this observation.
      if (disposed || revision !== currentRevision) {
        return
      }

      // A computation that suspends must suspend the computed's readers too,
      // instead of leaving them with its previous value.
      if (
        computedThing &&
        result === kSuspended &&
        computedThing._value !== kSuspended
      ) {
        computedThing.next(kSuspended)
        if (disposed || revision !== currentRevision) {
          return
        }
      }

      // If there are no tracked things, we can consider the observation complete
      if (listener.tracked.size === 0) {
        // Emit the final value if it was never delivered: either this is a pure
        // constant fn, or a dependency changed value before it completed and
        // this observation did not run in between (e.g. batched or deferred).
        if (result !== kSuspended && (prevTracked.size === 0 || valueChanged)) {
          observer.next?.(result)
        }
        observer.complete?.()
        disposer()
        return
      }

      // A rerun caused only by a dependency completing has nothing new to emit.
      if (result !== kSuspended && (currentRevision === 1 || valueChanged)) {
        observer.next?.(result)
      }
    },
  }

  const disposer = () => {
    if (disposed) {
      return
    }
    disposed = true
    listeners.delete(listener)
    pendingComputations.delete(listener)
    pendingObservers.delete(listener)
    if (computedThing) {
      computations.delete(computedThing)
    }
    const prevTracked = listener.tracked
    listener.tracked = new Set()
    releaseObserved(prevTracked)
  }

  // trigger initial run to populate tracked things and subscribe to changes
  listeners.add(listener)
  if (computedThing) {
    computations.set(computedThing, listener)
  }
  try {
    listener.callback()
  } catch (e) {
    disposer()
    throw e
  }
  return disposer
}

export function computed(fn) {
  const thing = new Thing(kSuspended, (thing) => {
    const dispose = createObservation(fn, thing, thing)
    return () => {
      dispose()
      // Sources can change while nobody observes this computed, so its cached
      // value would be stale on the next activation. A completed computed
      // keeps its final value, since that can no longer change.
      if (!thing._completed) {
        thing._value = kSuspended
      }
    }
  })
  thing._compute = fn
  return thing
}
