import React, { Suspense, use } from 'react'
import './App.css'
import { getRecord } from '@deadbeef84/thing/deepstream.ts'
import { useThing, useThingState, useThingSuspend } from './react'
import { debounce } from '@deadbeef84/thing/util.ts'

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
