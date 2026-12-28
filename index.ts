export const kSuspended: unique symbol = Symbol('suspended')
export type Suspended = typeof kSuspended

export interface Subscription {
  unsubscribe(): void
}

export interface Observer<T> {
  next?: (value: T) => void
  error?: (error: unknown) => void
  complete?: () => void
}

export type ObserverOrNext<T> = Observer<T> | ((value: T) => void)

// What onBecomeObserved may return: a cleanup to run when the thing becomes
// unobserved, or nothing.
export type Cleanup = (() => void) | null | undefined | void

// Declared with method syntax so its parameters are checked bivariantly:
// otherwise this field would make Thing<string> unassignable to
// Thing<unknown>.
export type OnBecomeObserved<T> = {
  onBecomeObserved(this: T, thing: T): Cleanup
}['onBecomeObserved']

interface Listener {
  computedThing: Thing<any> | undefined
  tracked: Set<object>
  valueChanged: boolean
  callback: () => void
}

interface TrackingContext {
  things: Set<object>
  activate: Array<() => void>
}

interface Ref {
  count: number
  onBecomeUnobserved: Cleanup
}

let tracked: TrackingContext | undefined
const listeners = new Set<Listener>()
const refCounts = new Map<object, Ref>()
const computations = new Map<object, Listener>()
const pendingComputations = new Set<Listener>()
const pendingObservers = new Set<Listener>()
let flushing = false
let batchDepth = 0

// Runs fn as a single batch: observers are notified once, after the outermost
// action exits, and only see the final state. Reads inside fn are untracked,
// so calling an action from an observer does not subscribe it to those reads.
export function action<R>(fn: () => R): R {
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

function refreshComputation(
  listener: Listener | undefined,
  visited?: Set<Listener>,
): void {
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

function flushPending(): void {
  if (flushing || batchDepth > 0) {
    return
  }

  flushing = true
  let failed = false
  let error: unknown
  try {
    while (pendingComputations.size || pendingObservers.size) {
      try {
        if (pendingComputations.size) {
          refreshComputation(pendingComputations.values().next().value)
        } else {
          const listener = pendingObservers.values().next().value!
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
export function notifyChange(thing: object, valueChanged = true): void {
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

export function reportObserved<T extends object>(
  thing: T,
  onBecomeObserved?: OnBecomeObserved<T>,
): void {
  const context = tracked
  if (!context || context.things.has(thing)) {
    return
  }

  context.things.add(thing)

  const existing = refCounts.get(thing)
  if (existing) {
    ++existing.count
    return
  }

  const ref: Ref = {
    count: 1,
    onBecomeUnobserved: null,
  }
  refCounts.set(thing, ref)
  // Start sources only after the listener has registered its dependencies.
  context.activate.push(() => {
    if (ref.count === 0) {
      return
    }
    ref.onBecomeUnobserved = onBecomeObserved?.call(thing, thing)
    // A synchronous source may finish before returning its cleanup function.
    if (ref.count === 0) {
      ref.onBecomeUnobserved?.()
    }
  })
}

function releaseObserved(things: Set<object>): void {
  for (const thing of things) {
    const ref = refCounts.get(thing)!
    if (--ref.count === 0) {
      refCounts.delete(thing)
      ref.onBecomeUnobserved?.()
    }
  }
}

// An error delivered through the async iterator, as opposed to a value.
interface IteratorFailure {
  value: unknown
  done: true
  error: true
}

// Unlike a general AsyncIterator, return() is always available.
export interface ThingIterator<T> extends AsyncIterator<T, undefined> {
  next(): Promise<IteratorResult<T, undefined>>
  return(): Promise<IteratorReturnResult<undefined>>
}

export class Thing<T = unknown> {
  _value: T | Suspended
  _error: unknown
  // Tracked separately from _error, since any value (even undefined) can be
  // an error.
  _failed = false
  _completed = false
  // Set by computed(): evaluates the computation for unobserved reads.
  declare _compute?: () => T
  declare _promise?: Promise<T | undefined>
  onBecomeObserved: OnBecomeObserved<this> | undefined

  // Starting suspended gives no value to infer T from (it defaults to unknown
  // unless given explicitly), instead of inferring T as the kSuspended symbol.
  constructor(value?: Suspended, onBecomeObserved?: OnBecomeObserved<Thing<T>>)
  constructor(value: T, onBecomeObserved?: OnBecomeObserved<Thing<T>>)
  constructor(
    value: T | Suspended,
    onBecomeObserved?: OnBecomeObserved<Thing<T>>,
  )
  constructor(
    value: T | Suspended = kSuspended,
    onBecomeObserved?: OnBecomeObserved<Thing<T>>,
  ) {
    this._value = value
    this.onBecomeObserved = onBecomeObserved
  }

  next(value: T | Suspended): void {
    if (this._value === kSuspended && value === kSuspended) {
      return
    }
    this._promise = undefined
    this._value = value
    notifyChange(this)
  }

  complete(): void {
    this._completed = true
    notifyChange(this, false)
  }

  error(e: unknown): void {
    this._error = e
    this._failed = true
    notifyChange(this, false)
  }

  get value(): T {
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

  update(fn: (value: T | Suspended) => T | Suspended): void {
    this.next(fn(this._value))
  }

  get isSuspended(): boolean {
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

  // Resolves with the first value, or undefined if the thing completes
  // without one.
  get promise(): Promise<T | undefined> {
    this._promise ??= new Promise<T | undefined>((resolve, reject) => {
      const subscription = observe(() => this.value, {
        next: (value) => {
          resolve(value)
          queueMicrotask(() => subscription.unsubscribe())
        },
        error: reject,
        complete: () => resolve(undefined),
      })
    })
    return this._promise
  }

  // Make this Promise-like so it can be awaited in async functions
  then<R1 = T | undefined, R2 = never>(
    onFulfilled?: ((value: T | undefined) => R1 | PromiseLike<R1>) | null,
    onRejected?: ((reason: unknown) => R2 | PromiseLike<R2>) | null,
  ): Promise<R1 | R2> {
    return this.promise.then(onFulfilled, onRejected)
  }

  subscribe(
    observer: ObserverOrNext<T | Suspended>,
    options: ObserveOptions & { notifySuspended: true },
  ): Subscription
  subscribe(observer: ObserverOrNext<T>, options?: ObserveOptions): Subscription
  subscribe(
    observer: ObserverOrNext<T | Suspended>,
    options?: ObserveOptions,
  ): Subscription {
    return observe<T>(this, observer as ObserverOrNext<T>, options)
  }

  [Symbol.asyncIterator](): ThingIterator<T> {
    const kDone: IteratorReturnResult<undefined> = {
      value: undefined,
      done: true,
    }
    // Results produced but not yet read, and reads waiting for a result.
    const buffered: Array<IteratorResult<T, undefined> | IteratorFailure> = []
    const waiting: Array<PromiseWithResolvers<IteratorResult<T, undefined>>> =
      []
    // Once the final result (completion or error) has been read, or return()
    // was called, every later read is done.
    let finished = false

    const settle = (
      result: IteratorResult<T, undefined> | IteratorFailure,
    ): Promise<IteratorResult<T, undefined>> => {
      if (result.done) {
        finished = true
      }
      return 'error' in result
        ? Promise.reject(result.value)
        : Promise.resolve(result)
    }
    const push = (result: IteratorResult<T, undefined> | IteratorFailure) => {
      const read = waiting.shift()
      if (read) {
        settle(result).then(read.resolve, read.reject)
      } else {
        buffered.push(result)
      }
    }

    const subscription = observe(this, {
      next: (value) => push({ value, done: false }),
      error: (e) => push({ value: e, done: true, error: true }),
      complete: () => push(kDone),
    })
    return {
      next: () => {
        const result = buffered.shift()
        if (result) {
          return settle(result)
        }
        if (finished) {
          return Promise.resolve(kDone)
        }
        const read = Promise.withResolvers<IteratorResult<T, undefined>>()
        waiting.push(read)
        return read.promise
      },
      return: () => {
        subscription.unsubscribe()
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

export interface ObserveOptions {
  // Also call next with kSuspended when the observed value suspends, once per
  // suspension, so the observer can tell its last value is no longer current.
  notifySuspended?: boolean
}

export function observe<T>(
  fnOrThing: Thing<T> | (() => T),
  observer: ObserverOrNext<NoInfer<T> | Suspended>,
  options: ObserveOptions & { notifySuspended: true },
): Subscription
export function observe<T>(
  fnOrThing: Thing<T> | (() => T),
  observer: ObserverOrNext<T>,
  options?: ObserveOptions,
): Subscription
export function observe<T>(
  fnOrThing: Thing<T> | (() => T),
  observer: ObserverOrNext<T | Suspended>,
  options?: ObserveOptions,
): Subscription {
  return createObservation<T>(
    fnOrThing,
    observer,
    undefined,
    options?.notifySuspended ?? false,
  )
}

function createObservation<T>(
  fnOrThing: Thing<T> | (() => T),
  observerOrNext: ObserverOrNext<T> | ObserverOrNext<T | Suspended>,
  computedThing?: Thing<T>,
  notifySuspended = false,
): Subscription {
  // With notifySuspended, next also receives kSuspended.
  const observer = (
    typeof observerOrNext === 'function'
      ? {
          next: observerOrNext,
          error: (e: unknown) => {
            throw e
          },
        }
      : observerOrNext
  ) as Observer<T | Suspended>

  let disposed = false
  let revision = 0
  // Whether the observer's last notification was kSuspended.
  let suspendedNotified = false
  const listener: Listener = {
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
      const context: TrackingContext = { things: new Set(), activate: [] }

      tracked = context
      let result: T | Suspended = kSuspended
      let failed = false
      let error: unknown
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
      let activationError: unknown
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

      if (result === kSuspended) {
        if (notifySuspended && !suspendedNotified) {
          suspendedNotified = true
          observer.next?.(kSuspended)
        }
        return
      }
      // A rerun caused only by a dependency completing has nothing new to
      // emit, unless the observer was last told the value is suspended.
      if (currentRevision === 1 || valueChanged || suspendedNotified) {
        suspendedNotified = false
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
  return { unsubscribe: disposer }
}

export function computed<T>(fn: () => T): Thing<T> {
  const thing: Thing<T> = new Thing<T>(kSuspended, (thing) => {
    const subscription = createObservation(fn, thing, thing)
    return () => {
      subscription.unsubscribe()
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
