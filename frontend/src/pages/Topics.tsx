import { useEffect, useState } from 'react'
import { api, TopicInfo } from '../api'

export default function Topics() {
  const [topics, setTopics] = useState<TopicInfo[]>([])
  const [search, setSearch] = useState('')
  const [newName, setNewName] = useState('')

  const load = () => api.getTopics().then(setTopics)
  useEffect(() => { load() }, [])

  const filtered = topics.filter((t) =>
    t.name.toLowerCase().includes(search.toLowerCase()),
  )

  const handleCreate = async () => {
    if (!newName.trim()) return
    await api.createTopic(newName.trim())
    setNewName('')
    load()
  }

  const handleDelete = async (name: string) => {
    await api.deleteTopic(name)
    load()
  }

  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between">
        <input
          className="rounded border border-border bg-surface px-3 py-2 text-sm text-text-primary placeholder-text-secondary outline-none focus:border-accent"
          placeholder="Search topics..."
          value={search}
          onChange={(e) => setSearch(e.target.value)}
        />
        <div className="flex gap-2">
          <input
            className="rounded border border-border bg-surface px-3 py-2 text-sm text-text-primary placeholder-text-secondary outline-none focus:border-accent"
            placeholder="New topic name"
            value={newName}
            onChange={(e) => setNewName(e.target.value)}
            onKeyDown={(e) => e.key === 'Enter' && handleCreate()}
          />
          <button
            className="rounded bg-accent px-4 py-2 text-sm font-medium text-white hover:bg-accent-hover transition-colors"
            onClick={handleCreate}
          >
            Create Topic
          </button>
        </div>
      </div>

      <div className="rounded-lg border border-border bg-surface overflow-hidden">
        <table className="w-full text-sm">
          <thead>
            <tr className="border-b border-border text-left text-text-secondary">
              <th className="px-4 py-3 font-medium">Topic Name</th>
              <th className="px-4 py-3 font-medium">Subscribers</th>
              <th className="px-4 py-3 font-medium">Messages</th>
              <th className="px-4 py-3 font-medium">Created</th>
              <th className="px-4 py-3 font-medium"></th>
            </tr>
          </thead>
          <tbody>
            {filtered.length === 0 && (
              <tr>
                <td colSpan={5} className="px-4 py-8 text-center text-text-secondary">
                  No topics yet. Create one to get started.
                </td>
              </tr>
            )}
            {filtered.map((t) => (
              <tr key={t.name} className="border-b border-border last:border-0 hover:bg-bg/50">
                <td className="px-4 py-3 font-mono text-xs">{t.name}</td>
                <td className="px-4 py-3">{t.subscriber_count}</td>
                <td className="px-4 py-3 tabular-nums">{t.message_count.toLocaleString()}</td>
                <td className="px-4 py-3 text-text-secondary">
                  {new Date(t.created_at).toLocaleString()}
                </td>
                <td className="px-4 py-3 text-right">
                  <button
                    className="text-xs text-error hover:underline"
                    onClick={() => handleDelete(t.name)}
                  >
                    Delete
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  )
}
