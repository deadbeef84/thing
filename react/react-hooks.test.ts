import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { after, test } from 'node:test'
import type { TestContext } from 'node:test'
import { Window } from 'happy-dom'
import React, { act } from 'react'
import { Thing, computed } from '../index.ts'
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
try {
  ;({ useComputed } = await import('./src/react.ts'))
} finally {
  hooks.deregister()
}

function mount(t: TestContext) {
  const container = document.createElement('div')
  document.body.appendChild(container)
  const root = createRoot(container)
  t.after(async () => {
    await act(() => root.unmount())
    container.remove()
  })
  return {
    container,
    render: (element: React.ReactNode) => act(() => root.render(element)),
    read: () => JSON.parse(container.textContent),
  }
}

function View({
  thing,
  onRender,
}: {
  thing: Thing<unknown>
  onRender?: () => void
}) {
  onRender?.()
  return React.createElement('pre', null, JSON.stringify(useComputed(thing)))
}

test('useComputed keeps the last value while a newly selected source loads', async (t) => {
  const view = mount(t)
  const ready = new Thing('A')
  const pending = new Thing()
  await view.render(React.createElement(View, { thing: ready }))

  await view.render(React.createElement(View, { thing: pending }))

  assert.deepEqual(view.read(), { value: 'A', isLoading: true })
  await act(() => pending.next('B'))
  assert.deepEqual(view.read(), { value: 'B', isLoading: false })
})

test('useComputed shows loading when a loaded source suspends again', async (t) => {
  const view = mount(t)
  const selectReady = new Thing(true)
  const ready = new Thing('ready')
  const pending = new Thing()
  const selected = computed(() => selectReady.value ? ready.value : pending.value)
  await view.render(React.createElement(View, { thing: selected }))
  assert.deepEqual(view.read(), { value: 'ready', isLoading: false })

  await act(() => selectReady.next(false))

  assert.deepEqual(view.read(), { value: 'ready', isLoading: true })
  await act(() => pending.next('available'))
  assert.deepEqual(view.read(), { value: 'available', isLoading: false })
})

test('useComputed does not re-render when the value is unchanged', async (t) => {
  const view = mount(t)
  const source = new Thing('A')
  let renders = 0
  await view.render(React.createElement(View, { thing: source, onRender: () => renders++ }))
  const rendersAfterMount = renders

  await act(() => source.next('A'))

  assert.equal(renders, rendersAfterMount)
  await act(() => source.next('B'))
  assert.equal(renders, rendersAfterMount + 1)
  assert.deepEqual(view.read(), { value: 'B', isLoading: false })
})
