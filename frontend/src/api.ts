const BASE = ''

export interface Stats {
  node_id?: string
  messages_per_sec: number
  total_messages: number
  total_delivered: number
  total_dead: number
  active_subscribers: number
  active_topics: number
  active_nodes?: number
  uptime_seconds: number
}

export interface TopicInfo {
  name: string
  subscriber_count: number
  message_count: number
  created_at: string
}

export interface Message {
  message_id: string
  seq_id: number
  topic: string
  payload: unknown
  status: string
  published_at: string
}

export interface DeadLetter {
  id: number
  message_id: string
  subscriber_id: string
  status: string
  attempts: number
  topic: string
  payload: unknown
  published_at: string
}

export interface NodeInfo {
  id: string
  address: string
  status: string
  connections: number
  key_range: number
  last_seen?: string
}

export interface PublishResponse {
  message_id: string
  topic: string
  subscribers: number
  published_at: string
}

async function get<T>(path: string): Promise<T> {
  const res = await fetch(BASE + path)
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`)
  return res.json()
}

async function post<T>(path: string, body: unknown): Promise<T> {
  const res = await fetch(BASE + path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  })
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`)
  return res.json()
}

async function del(path: string): Promise<void> {
  const res = await fetch(BASE + path, { method: 'DELETE' })
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`)
}

export const api = {
  getStats: () => get<Stats>('/api/stats'),
  getTopics: () => get<{ topics: TopicInfo[] }>('/api/topics').then(r => r.topics ?? []),
  createTopic: (name: string) => post<TopicInfo>('/api/topics', { name }),
  deleteTopic: (name: string) => del(`/api/topics/${name}`),
  publish: (topic: string, payload: unknown) =>
    post<PublishResponse>('/api/publish', { topic, payload }),
  getMessages: (params?: { topic?: string; status?: string; limit?: number }) => {
    const q = new URLSearchParams()
    if (params?.topic) q.set('topic', params.topic)
    if (params?.status) q.set('status', params.status)
    if (params?.limit) q.set('limit', String(params.limit))
    return get<{ messages: Message[] }>(`/api/messages?${q}`).then(r => r.messages ?? [])
  },
  getDeadLetters: (topic?: string) => {
    const q = topic ? `?topic=${topic}` : ''
    return get<{ dead_letters: DeadLetter[] }>(`/api/dlq${q}`).then(r => r.dead_letters ?? [])
  },
  retryDeadLetter: (id: number) => post<{ status: string }>(`/api/dlq/${id}/retry`, {}),
  getNodes: () => get<{ nodes: NodeInfo[] }>('/api/nodes').then(r => r.nodes ?? []),
}
