import React, { Suspense, use } from 'react'
import './App.css'
import makeDeepstream from '@deadbeef84/thing/deepstream.ts'
import { useThing, useThingState, useThingSuspend } from './react'
import { action } from '@deadbeef84/thing'
import { debounce } from '@deadbeef84/thing/util.ts'

import deepstream from '@nxtedition/deepstream.io-client-js'

const ds = deepstream(
  typeof process === 'undefined'
    ? 'wss://localhost:4430/deepstream'
    : 'ws://localhost:6020/deepstream',
  {
    schedule: (cb) => {
      action(cb)
    },
  },
)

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
  const { hits } = getRecord<{ hits: string[] }>(
    `${JSON.stringify(search)}:search?`,
    4,
  ).data
  return hits
    .map((id) => getRecord<{ value?: string }>(`${id}:asset.title?`))
    .map((asset) => asset.data.value ?? 'Untitled')
}

const Users = ({ query }: { query: string }) => {
  const isLoading = undefined, assets = useThingSuspend(
    () => getSearch(query),
    [query],
  )

  // const { value: assets = [], isLoading } = useThing(
  //   () => getSearch(query),
  //   [query],
  // )

  return (
    <ul>
      {assets?.map((title, index) => (
        <li key={index}>{title}</li>
      ))}
    </ul>
  )
}

const App = () => {
  const [search, setSearch, searchThing] = useThingState('')
  const { value: debounced = '' } = useThing(searchThing, debounce(1000), [searchThing])

  return (
    <div className="content">
      <h1>Rsbuild with React</h1>
      <p>Start building amazing things with Rsbuild.</p>
      <input
        type="search"
        value={search}
        onChange={(e) => setSearch(e.target.value)}
      />
      <div>{search} / {debounced}</div>
      <Suspense fallback={<div>Loading...</div>}>
        <Users query={debounced} />
      </Suspense>
    </div>
  )
}

export default App
