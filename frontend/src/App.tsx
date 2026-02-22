import { NavLink, Route, Routes } from 'react-router-dom'
import { useEffect, useState } from 'react'
import { api } from './api'
import Overview from './pages/Overview'
import Topics from './pages/Topics'
import Messages from './pages/Messages'
import Nodes from './pages/Nodes'
import Playground from './pages/Playground'

const navItems = [
  { to: '/', label: 'Overview' },
  { to: '/topics', label: 'Topics' },
  { to: '/messages', label: 'Messages' },
  { to: '/nodes', label: 'Nodes' },
  { to: '/playground', label: 'Playground' },
]

export default function App() {
  const [healthy, setHealthy] = useState(true)

  useEffect(() => {
    const check = () =>
      api.getStats().then(() => setHealthy(true)).catch(() => setHealthy(false))
    check()
    const id = setInterval(check, 5000)
    return () => clearInterval(id)
  }, [])

  return (
    <div className="min-h-screen">
      <nav className="sticky top-0 z-50 border-b border-border bg-bg/80 backdrop-blur">
        <div className="mx-auto flex h-14 max-w-7xl items-center justify-between px-6">
          <div className="flex items-center gap-2">
            <span
              className={`inline-block h-2 w-2 rounded-full animate-pulse-dot ${
                healthy ? 'bg-success' : 'bg-error'
              }`}
            />
            <span className="text-lg font-semibold tracking-tight">Conduit</span>
          </div>
          <div className="flex gap-6">
            {navItems.map((item) => (
              <NavLink
                key={item.to}
                to={item.to}
                end={item.to === '/'}
                className={({ isActive }) =>
                  `text-sm transition-colors ${
                    isActive
                      ? 'text-text-primary border-b-2 border-accent pb-[15px]'
                      : 'text-text-secondary hover:text-text-primary'
                  }`
                }
              >
                {item.label}
              </NavLink>
            ))}
          </div>
        </div>
      </nav>

      <main className="mx-auto max-w-7xl px-6 py-8">
        <Routes>
          <Route path="/" element={<Overview />} />
          <Route path="/topics" element={<Topics />} />
          <Route path="/messages" element={<Messages />} />
          <Route path="/nodes" element={<Nodes />} />
          <Route path="/playground" element={<Playground />} />
        </Routes>
      </main>
    </div>
  )
}
