import type { DsRecord, DeepstreamClient, RpcMethodDef } from '@nxtedition/deepstream.io-client-js'
import { kSuspended, notifyChange, reportObserved, Thing } from './index.ts'

// The data type of the record named Name, the same lookup the client uses:
// unknown for names that match no key (or key pattern) in the Records table.
type Lookup<Table, Name> = Name extends keyof Table ? Table[Name] : unknown

export default function <
  Records extends Record<string, unknown>,
  RpcMethods extends Record<string, RpcMethodDef>,
>(ds: DeepstreamClient<Records, RpcMethods>) {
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

  class Record<T = unknown> extends Thing<T> {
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

  // A constructor can't declare its own type parameters, so the exported class
  // is typed with a construct signature that infers T from the record name.
  interface RecordConstructor {
    new <Name extends string, T = Lookup<Records, Name>>(
      name: Name,
      state?: number,
    ): Record<T>
    readonly prototype: Record<any>
  }

  const cache = new Map<string, Record<any>>()

  function getRecord<Name extends string, T = Lookup<Records, Name>>(
    recordName: Name,
    state: number = ds.record.SERVER,
  ): Record<T> {
    const key = `${recordName}:${state}`
    let record = cache.get(key)
    if (!record) {
      record = new Record<T>(recordName, state)
      cache.set(key, record)
    }
    return record
  }

  return { Record: Record as RecordConstructor, getRecord }
}
