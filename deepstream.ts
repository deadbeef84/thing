import deepstream from '@nxtedition/deepstream.io-client-js'
import type { DsRecord } from '@nxtedition/deepstream.io-client-js'
import { kSuspended, notifyChange, reportObserved, Thing } from './index.ts'

const ds = deepstream(
  typeof process === 'undefined'
    ? 'wss://localhost:4430/deepstream'
    : 'ws://localhost:6020/deepstream',
  {
    schedule: (cb) => {
      setTimeout(cb, 0)
    },
  },
)

ds.login(
  {
    type: 'secret',
    secret: '<SECRET>',
  },
  (success) => {
    console.log('logged in', success)
  },
)

// The opaque value passed to record.subscribe() is the Record to update.
function onUpdate(record: DsRecord<any>, opaque: unknown): void {
  const thing = opaque as Record<unknown>
  if (record.state >= thing.minState) {
    thing.next(record.data)
  } else if (thing._value !== kSuspended) {
    // Readiness dropped below the minimum, so the data is no longer valid.
    thing.next(kSuspended)
  } else {
    // The data stays suspended, but state and version observers must update.
    notifyChange(thing)
  }
}

export class Record<T = unknown> extends Thing<T> {
  // Declared (not class fields), so they add no runtime initialization.
  declare name: string
  declare minState: number
  // The subscribed deepstream record while this Record is observed.
  declare _record?: DsRecord<T> | null

  constructor(name: string, state: number = ds.record.SERVER) {
    const record = ds.record.getRecord<string, T>(name)
    const value = record.state < state ? kSuspended : record.data
    record.unref()

    super(value, (self) => {
      const thing = self as Record<T>
      const record = (thing._record ??= ds.record
        .getRecord<string, T>(name)
        .subscribe(onUpdate, thing))
      // subscribe() does not replay the current state, and the record may have
      // changed since construction or while this Record was unobserved.
      onUpdate(record, thing)
      return () => {
        thing._record!.unsubscribe(onUpdate, thing).unref()
        thing._record = null
      }
    })

    this.name = name
    this.minState = state
  }

  get data(): T {
    return this.value
  }

  get state(): number {
    reportObserved(this, this.onBecomeObserved)

    if (this._record) {
      return this._record.state
    }
    
    const record = ds.record.getRecord(this.name)
    const state = record.state
    record.unref()
    return state
  }

  get version(): string {
    reportObserved(this, this.onBecomeObserved)

    if (this._record) {
      return this._record.version
    }
    
    const record = ds.record.getRecord(this.name)
    const version = record.version
    record.unref()
    return version
  }
}

export function getRecord<T = unknown>(
  recordName: string,
  state: number = ds.record.SERVER,
): Record<T> {
  return new Record<T>(recordName, state)
}
