import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { after, test } from 'node:test'
import type { TestContext } from 'node:test'
import { Window } from 'happy-dom'
import React, { act } from 'react'
import { Thing } from '../index.ts'
import type * as Hooks from './src/react.ts'

const window = new Window()
const globals = {
  window,
  document: window.document,
  IS_REACT_ACT_ENVIRONMENT: true,
}
const previousGlobals = new Map()
for (const [name, value] of Object.entries(globals)) {
  previousGlobals.set(name, Object.getOwnPropertyDescriptor(globalThis, name))
  Object.defineProperty(globalThis, name, { configurable: true, writable: true, value })
}
after(async () => {
  await window.happyDOM.close()
  for (const [name, descriptor] of previousGlobals) {
    if (descriptor) {
      Object.defineProperty(globalThis, name, descriptor)
    } else {
      delete (globalThis as Record<string, unknown>)[name]
    }
  }
})
const { createRoot } = await import('react-dom/client')

// Always test the current checkout, independent of npm/yarn link configuration.
const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === '@deadbeef84/thing') {
      return nextResolve(new URL('../index.ts', import.meta.url).href, context)
    }
    if (specifier === '@deadbeef84/thing/util.ts') {
      return nextResolve(new URL('../util.ts', import.meta.url).href, context)
    }
    return nextResolve(specifier, context)
  },
})
let useComputed: typeof Hooks.useComputed
let useValueAsThing: typeof Hooks.useValueAsThing
try {
  ;({ useComputed, useValueAsThing } = await import('./src/react.ts'))
} finally {
  hooks.deregister()
}

function mount(t: TestContext) {
  const container = document.createElement('div')
  document.body.appendChild(container)
  const caught: unknown[] = []
  const root = createRoot(container, { onCaughtError: (error) => caught.push(error) })
  t.after(async () => {
    await act(() => root.unmount())
    container.remove()
  })
  return {
    container,
    caught,
    render: (element: React.ReactNode) => act(() => root.render(element)),
  }
}

function View({ thing }: { thing: Thing<unknown> }) {
  return React.createElement('pre', null, JSON.stringify(useComputed(thing)))
}

test('useComputed marks a newly selected suspended source as loading', async (t) => {
  const view = mount(t)
  const ready = new Thing('A')
  const pending = new Thing()
  await view.render(React.createElement(View, { thing: ready }))
  assert.deepEqual(JSON.parse(view.container.textContent), { value: 'A', isLoading: false })

  await view.render(React.createElement(View, { thing: pending }))

  assert.equal(JSON.parse(view.container.textContent).isLoading, true)
  await act(() => pending.next('B'))
  assert.deepEqual(JSON.parse(view.container.textContent), { value: 'B', isLoading: false })
})

test('useComputed clears loading when the resolved value is undefined', async (t) => {
  const view = mount(t)
  const source = new Thing()
  await view.render(React.createElement(View, { thing: source }))
  assert.equal(JSON.parse(view.container.textContent).isLoading, true)

  await act(() => source.next(undefined))

  assert.equal(JSON.parse(view.container.textContent).isLoading, false)
  assert.equal(JSON.parse(view.container.textContent).value, undefined)
})

test('useComputed routes errors after mounting to the React error boundary', async (t) => {
  class Boundary extends React.Component<
    { children?: React.ReactNode },
    { error: Error | null }
  > {
    state: { error: Error | null } = { error: null }
    static getDerivedStateFromError(error: Error) {
      return { error }
    }
    render() {
      return this.state.error
        ? React.createElement('span', null, this.state.error.message)
        : this.props.children
    }
  }
  const view = mount(t)
  const source = new Thing('loaded')
  const failure = new Error('server failure')
  await view.render(React.createElement(Boundary, null, React.createElement(View, { thing: source })))

  await assert.doesNotReject(async () => {
    await act(() => source.error(failure))
  })

  assert.equal(view.container.textContent, 'server failure')
  assert.deepEqual(view.caught, [failure])
})

test('useValueAsThing updates a child without publishing during its parent render', async (t) => {
  const warnings = t.mock.method(console, 'error', () => {})
  function Parent({ value }: { value: number }) {
    return React.createElement(View, { thing: useValueAsThing(value) })
  }
  const view = mount(t)
  await view.render(React.createElement(Parent, { value: 1 }))

  await view.render(React.createElement(Parent, { value: 2 }))

  assert.deepEqual(JSON.parse(view.container.textContent), { value: 2, isLoading: false })
  assert.deepEqual(view.caught, [])
  assert.equal(warnings.mock.callCount(), 0)
})
