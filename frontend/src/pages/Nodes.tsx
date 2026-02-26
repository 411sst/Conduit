import { useEffect, useState } from 'react'
import { api, NodeInfo } from '../api'

export default function Nodes() {
  const [nodes, setNodes] = useState<NodeInfo[]>([])

  useEffect(() => {
    const poll = () => api.getNodes().then(setNodes).catch(() => {})
    poll()
    const id = setInterval(poll, 5000)
    return () => clearInterval(id)
  }, [])

  const ringTotal = nodes.reduce((s, n) => s + n.key_range, 0) || 1

  return (
    <div className="space-y-6">
      <div className="grid grid-cols-3 gap-4">
        {nodes.map((n) => (
          <div key={n.id} className="rounded-lg border border-border bg-surface p-5">
            <div className="flex items-center gap-2">
              <span
                className={`inline-block h-2 w-2 rounded-full ${
                  n.status === 'online' ? 'bg-success' : 'bg-error'
                }`}
              />
              <span className="font-mono text-sm font-medium">{n.id}</span>
            </div>
            <div className="mt-3 space-y-1 text-sm text-text-secondary">
              {n.address && <p>Address: {n.address}</p>}
              <p>Connections: {n.connections}</p>
              <p>Key Range: {(n.key_range * 100).toFixed(1)}%</p>
              {n.last_seen && <p>Last Seen: {new Date(n.last_seen).toLocaleTimeString()}</p>}
            </div>
          </div>
        ))}
        {nodes.length === 0 && (
          <div className="col-span-3 rounded-lg border border-border bg-surface p-8 text-center text-text-secondary">
            No nodes detected. Running in single-node mode.
          </div>
        )}
      </div>

      {nodes.length > 0 && (
        <div className="rounded-lg border border-border bg-surface p-5">
          <p className="mb-4 text-sm font-medium text-text-secondary">
            Consistent Hash Ring
          </p>
          <div className="flex justify-center">
            <svg viewBox="0 0 200 200" width={300} height={300}>
              <circle cx={100} cy={100} r={80} fill="none" stroke="#1F1F1F" strokeWidth={8} />
              {nodes.map((n, i) => {
                const startAngle = nodes.slice(0, i).reduce((s, x) => s + (x.key_range / ringTotal) * 360, 0)
                const sweep = (n.key_range / ringTotal) * 360
                const midAngle = ((startAngle + sweep / 2) * Math.PI) / 180
                const colors = ['#6366F1', '#22C55E', '#F59E0B', '#EF4444', '#8B5CF6']
                const color = colors[i % colors.length]

                const x1 = 100 + 80 * Math.cos(((startAngle - 90) * Math.PI) / 180)
                const y1 = 100 + 80 * Math.sin(((startAngle - 90) * Math.PI) / 180)
                const x2 = 100 + 80 * Math.cos(((startAngle + sweep - 90) * Math.PI) / 180)
                const y2 = 100 + 80 * Math.sin(((startAngle + sweep - 90) * Math.PI) / 180)
                const large = sweep > 180 ? 1 : 0

                const lx = 100 + 60 * Math.cos(midAngle - Math.PI / 2)
                const ly = 100 + 60 * Math.sin(midAngle - Math.PI / 2)

                return (
                  <g key={n.id}>
                    <path
                      d={`M ${x1} ${y1} A 80 80 0 ${large} 1 ${x2} ${y2}`}
                      fill="none"
                      stroke={color}
                      strokeWidth={8}
                    />
                    <circle cx={x1} cy={y1} r={4} fill={color} />
                    <text x={lx} y={ly} textAnchor="middle" fill="#EDEDED" fontSize={8} fontFamily="monospace">
                      {n.id}
                    </text>
                  </g>
                )
              })}
            </svg>
          </div>
        </div>
      )}
    </div>
  )
}
