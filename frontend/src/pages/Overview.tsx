import { useEffect, useState } from 'react'
import { AreaChart, Area, XAxis, YAxis, ResponsiveContainer, Tooltip } from 'recharts'
import { api, Stats } from '../api'
import StatCard from '../components/StatCard'

interface RatePoint {
  time: string
  rate: number
}

export default function Overview() {
  const [stats, setStats] = useState<Stats | null>(null)
  const [history, setHistory] = useState<RatePoint[]>([])

  useEffect(() => {
    const poll = () =>
      api.getStats().then((s) => {
        setStats(s)
        setHistory((prev) => {
          const next = [
            ...prev,
            { time: new Date().toLocaleTimeString(), rate: Math.round(s.messages_per_sec) },
          ]
          return next.slice(-60)
        })
      })
    poll()
    const id = setInterval(poll, 1000)
    return () => clearInterval(id)
  }, [])

  if (!stats) return <div className="text-text-secondary">Loading...</div>

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-4 gap-4">
        <StatCard label="Messages / sec" value={Math.round(stats.messages_per_sec)} />
        <StatCard label="Total Delivered" value={(stats.total_delivered ?? 0).toLocaleString()} />
        <StatCard label="Active Subscribers" value={stats.active_subscribers} />
        <StatCard label="Active Topics" value={stats.active_topics} />
      </div>

      <div className="rounded-lg border border-border bg-surface p-5">
        <p className="mb-4 text-sm font-medium text-text-secondary">Throughput (msg/sec)</p>
        <ResponsiveContainer width="100%" height={280}>
          <AreaChart data={history}>
            <defs>
              <linearGradient id="grad" x1="0" y1="0" x2="0" y2="1">
                <stop offset="0%" stopColor="#6366F1" stopOpacity={0.3} />
                <stop offset="100%" stopColor="#6366F1" stopOpacity={0} />
              </linearGradient>
            </defs>
            <XAxis dataKey="time" stroke="#6B6B6B" tick={{ fontSize: 11 }} />
            <YAxis stroke="#6B6B6B" tick={{ fontSize: 11 }} />
            <Tooltip
              contentStyle={{ background: '#111111', border: '1px solid #1F1F1F', borderRadius: 8 }}
              labelStyle={{ color: '#EDEDED' }}
            />
            <Area type="monotone" dataKey="rate" stroke="#6366F1" fill="url(#grad)" strokeWidth={2} />
          </AreaChart>
        </ResponsiveContainer>
      </div>

      <div className="grid grid-cols-2 gap-4">
        <div className="rounded-lg border border-border bg-surface p-5">
          <p className="mb-3 text-sm font-medium text-text-secondary">Delivery Stats</p>
          <div className="space-y-2 text-sm">
            <div className="flex justify-between">
              <span className="text-text-secondary">Delivered</span>
              <span className="text-success">{stats.total_delivered.toLocaleString()}</span>
            </div>
            <div className="flex justify-between">
              <span className="text-text-secondary">Dead Letters</span>
              <span className="text-error">{stats.total_dead.toLocaleString()}</span>
            </div>
            <div className="flex justify-between">
              <span className="text-text-secondary">Uptime</span>
              <span>{Math.floor(stats.uptime_seconds / 60)}m</span>
            </div>
          </div>
        </div>
        <div className="rounded-lg border border-border bg-surface p-5">
          <p className="mb-3 text-sm font-medium text-text-secondary">Cluster</p>
          <div className="space-y-2 text-sm">
            {stats.node_id && (
              <div className="flex justify-between">
                <span className="text-text-secondary">Node</span>
                <span className="font-mono text-xs">{stats.node_id}</span>
              </div>
            )}
            <div className="flex justify-between">
              <span className="text-text-secondary">Active Nodes</span>
              <span>{stats.active_nodes ?? 1}</span>
            </div>
          </div>
        </div>
      </div>
    </div>
  )
}
