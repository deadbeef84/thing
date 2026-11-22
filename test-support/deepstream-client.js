// Exercise the installed client's Record implementation, replacing only its
// transport and login. This preserves real subscription and reference behavior.
const { default: NativeRecord } = await import(new URL(
  './record/record.js',
  import.meta.resolve('@nxtedition/deepstream.io-client-js'),
))

export const State = NativeRecord.STATE
export const records = new Map()

const handler = {
  _connection: { sendMsg: () => true },
  _onPruning: () => {},
  _client: { emit: () => {} },
}

const client = {
  login: () => {},
  record: {
    ...State,
    getRecord(name) {
      let record = records.get(name)
      if (!record) {
        record = new NativeRecord(name, handler)
        records.set(name, record)
      }
      return record.ref()
    },
  },
}

export function publish(record, {
  state = record.state,
  data = record.data,
  version = record.version,
}) {
  record._state = state
  record._data = data
  record._version = version
  record._emitUpdate()
}

export default () => client
