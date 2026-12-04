import type { DeepstreamClient, DsRecord } from '@nxtedition/deepstream.io-client-js'

// The client's Record, plus the internals that publish() drives directly.
interface NativeRecordInstance extends DsRecord<unknown> {
  _state: number
  _data: unknown
  _version: string
  _emitUpdate(): void
}

interface NativeRecordClass {
  new (name: string, handler: object): NativeRecordInstance
  STATE: { VOID: 0; CLIENT: 1; SERVER: 2; STALE: 3; PROVIDER: 4 }
}

// Exercise the installed client's Record implementation, replacing only its
// transport and login. This preserves real subscription and reference behavior.
const { default: NativeRecord }: { default: NativeRecordClass } = await import(
  new URL(
    './record/record.js',
    import.meta.resolve('@nxtedition/deepstream.io-client-js'),
  ).href
)

export const State = NativeRecord.STATE
export const records = new Map<string, NativeRecordInstance>()

const handler = {
  _connection: { sendMsg: () => true },
  _onPruning: () => {},
  _client: { emit: () => {} },
}

// Only the parts of the client that deepstream.ts uses.
export const client = {
  record: {
    ...State,
    getRecord(name: string) {
      let record = records.get(name)
      if (!record) {
        record = new NativeRecord(name, handler)
        records.set(name, record)
      }
      return record.ref()
    },
  },
} as unknown as DeepstreamClient

export function publish(
  record: NativeRecordInstance,
  {
    state = record.state,
    data = record.data,
    version = record.version,
  }: { state?: number; data?: unknown; version?: string },
) {
  record._state = state
  record._data = data
  record._version = version
  record._emitUpdate()
}

