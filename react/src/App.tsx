import { Suspense, useState } from 'react'
import './App.css'
import makeDeepstream from '@deadbeef84/thing/deepstream.ts'
import {
  useThing,
  useThingSuspend,
  useValueAsThing,
} from './react'
import { action } from '@deadbeef84/thing'
import { debounce } from '@deadbeef84/thing/util.ts'

import deepstream from '@nxtedition/deepstream.io-client-js'

interface Domains {
  ':asset.title?': { value: string },
  ':search?': { hits: string[] }
}

type Records = {
  [Domain in keyof Domains as `${string}${Domain}`]: Domains[Domain]
}

const ds = deepstream<Records, {}>(
  typeof process === 'undefined'
    ? 'wss://localhost:4430/deepstream'
    : 'ws://localhost:6020/deepstream',
  {
    schedule: (cb) => {
      action(cb)
    },
  },
)
ds.on('error', (error) => {
  console.error('Deepstream error:', error)
})

ds.login(
  {
    type: 'basic',
    username: 'nxt',
    password: 'nxt',
  },
  (success) => {
    console.log('logged in', success)
  },
)

const { getRecord } = makeDeepstream(ds)

function getSearch(query: string): string[] {
  const search = {
    type: 'simple',
    query,
    count: 10,
  }
  const { hits } = getRecord(
    `${JSON.stringify(search)}:search?`,
    ds.record.PROVIDER,
  ).data
  return hits
    .map((id) => getRecord(`${id}:asset.title?`))
    .map((asset) => asset.data.value ?? 'Untitled')
}

const Users = ({ query }: { query: string }) => {
  const assets = useThingSuspend(
    useValueAsThing(query),
    (query) => getSearch(query.value),
  )

  return (
    <ul>
      {assets?.map((title, index) => (
        <li key={index}>{title}</li>
      ))}
    </ul>
  )
}

const App = () => {
  const [search, setSearch] = useState('')
  const { value: debounced = '', isLoading } = useThing(
    useValueAsThing(search),
    debounce(400),
  )

  return (
    <div className="content">
      <h1>Rsbuild with React</h1>
      <p>Start building amazing things with Rsbuild.</p>
      <input
        type="search"
        value={search}
        onChange={(e) => setSearch(e.target.value)}
      />
      <div>
        {search} / {debounced} {isLoading ? 'Loading...' : ''}
      </div>
      <Suspense fallback={<div style={{ color: 'red' }}>Loading...</div>}>
        <Users query={debounced} />
      </Suspense>
    </div>
  )
}

export default App
