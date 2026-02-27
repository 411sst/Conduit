import { useEffect, useRef, useState } from 'react'
import { api, PublishResponse } from '../api'
import { useWebSocket, WSMessage } from '../hooks/useWebSocket'

export default function Playground() {
  const [pubTopic, setPubTopic] = useState('demo')
  const [payload, setPayload] = useState('{\n  "hello": "world"\n}')
  const [pubResult, setPubResult] = useState<PublishResponse | null>(null)
  const [jsonError, setJsonError] = useState('')

  const [subTopic, setSubTopic] = useState('demo')
  const [subscribedTopics, setSubscribedTopics] = useState<string[]>([])
  const { connected, messages, subscribe, unsubscribe, ack, clearMessages, reconnect } = useWebSocket()

  // Track connection transitions for the "Reconnected" flash
  const prevConnected = useRef(false)
  const hasEverConnected = useRef(false)
  const [showReconnected, setShowReconnected] = useState(false)

  useEffect(() => {
    if (connected) {
      // Re-subscribe to all previously subscribed topics after reconnection
      if (hasEverConnected.current && !prevConnected.current && subscribedTopics.length > 0) {
        subscribedTopics.forEach((t) => subscribe(t))
        setShowReconnected(true)
        setTimeout(() => setShowReconnected(false), 2500)
      }
      hasEverConnected.current = true
    }
    prevConnected.current = connected
  }, [connected, subscribe, subscribedTopics])

  const handlePublish = async () => {
    try {
      const parsed = JSON.parse(payload)
      setJsonError('')
      const res = await api.publish(pubTopic, parsed)
      setPubResult(res)
    } catch (e) {
      if (e instanceof SyntaxError) setJsonError('Invalid JSON')
      else setJsonError(String(e))
    }
  }

  const handleSubscribe = () => {
    if (!subTopic.trim() || subscribedTopics.includes(subTopic)) return
    subscribe(subTopic)
    setSubscribedTopics((prev) => [...prev, subTopic])
  }

  const handleUnsubscribe = (topic: string) => {
    unsubscribe(topic)
    setSubscribedTopics((prev) => prev.filter((t) => t !== topic))
  }

  const incomingMessages = messages.filter(
    (m): m is WSMessage & { type: 'message' } => m.type === 'message',
  )

  return (
    <div className="grid grid-cols-2 gap-6">
      {/* Publisher */}
      <div className="space-y-4">
        <h2 className="text-lg font-semibold">Publisher</h2>
        <div>
          <label className="mb-1 block text-xs text-text-secondary">Topic</label>
          <input
            className="w-full rounded border border-border bg-surface px-3 py-2 text-sm text-text-primary outline-none focus:border-accent"
            value={pubTopic}
            onChange={(e) => setPubTopic(e.target.value)}
          />
        </div>
        <div>
          <label className="mb-1 block text-xs text-text-secondary">Payload (JSON)</label>
          <textarea
            className="w-full rounded border border-border bg-surface px-3 py-2 font-mono text-sm text-text-primary outline-none focus:border-accent"
            rows={6}
            value={payload}
            onChange={(e) => {
              setPayload(e.target.value)
              setJsonError('')
            }}
          />
          {jsonError && <p className="mt-1 text-xs text-error">{jsonError}</p>}
        </div>
        <button
          className="w-full rounded bg-accent py-2 text-sm font-medium text-white hover:bg-accent-hover transition-colors"
          onClick={handlePublish}
        >
          Publish
        </button>

        {pubResult && (
          <div className="rounded border border-border bg-surface p-4 text-sm">
            <p className="text-text-secondary">Delivery Confirmation</p>
            <div className="mt-2 space-y-1 font-mono text-xs">
              <p>ID: {pubResult.message_id}</p>
              <p>Subscribers: {pubResult.subscribers}</p>
              <p>Time: {new Date(pubResult.published_at).toLocaleTimeString()}</p>
            </div>
          </div>
        )}
      </div>

      {/* Subscriber */}
      <div className="space-y-4">
        <div className="flex items-center justify-between">
          <h2 className="text-lg font-semibold">Subscriber</h2>
          <span
            className={`inline-flex items-center gap-1.5 text-xs ${
              connected ? 'text-success' : 'text-error'
            }`}
          >
            <span className={`inline-block h-1.5 w-1.5 rounded-full ${connected ? 'bg-success' : 'bg-error'}`} />
            {connected ? 'Connected' : 'Disconnected'}
          </span>
        </div>

        {/* Reconnected flash */}
        {showReconnected && (
          <div className="rounded border border-success/30 bg-success/10 px-4 py-2 text-sm text-success flex items-center gap-2">
            <span className="inline-block h-2 w-2 rounded-full bg-success" />
            Reconnected — re-subscribed to {subscribedTopics.length} topic{subscribedTopics.length !== 1 ? 's' : ''}
          </div>
        )}

        {/* Disconnected banner with reconnect button */}
        {!connected && (
          <div className="rounded-lg border border-error/30 bg-error/5 p-6 text-center space-y-3">
            <div className="flex justify-center">
              <div className="h-10 w-10 rounded-full border-2 border-error/40 flex items-center justify-center">
                <span className="text-error text-lg">!</span>
              </div>
            </div>
            <p className="text-sm text-text-primary font-medium">Connection Lost</p>
            <p className="text-xs text-text-secondary">
              The WebSocket connection was closed. This can happen when you navigate away or the server restarts.
            </p>
            <button
              className="rounded bg-accent px-6 py-2 text-sm font-medium text-white hover:bg-accent-hover transition-colors"
              onClick={reconnect}
            >
              Reconnect
            </button>
          </div>
        )}

        {connected && (
          <>
            <div className="flex gap-2">
              <input
                className="flex-1 rounded border border-border bg-surface px-3 py-2 text-sm text-text-primary outline-none focus:border-accent"
                placeholder="Topic name"
                value={subTopic}
                onChange={(e) => setSubTopic(e.target.value)}
                onKeyDown={(e) => e.key === 'Enter' && handleSubscribe()}
              />
              <button
                className="rounded bg-accent px-4 py-2 text-sm font-medium text-white hover:bg-accent-hover transition-colors"
                onClick={handleSubscribe}
              >
                Subscribe
              </button>
            </div>

            {subscribedTopics.length > 0 && (
              <div className="flex flex-wrap gap-2">
                {subscribedTopics.map((t) => (
                  <span
                    key={t}
                    className="inline-flex items-center gap-1 rounded bg-surface border border-border px-2 py-1 text-xs"
                  >
                    {t}
                    <button className="text-text-secondary hover:text-error" onClick={() => handleUnsubscribe(t)}>
                      x
                    </button>
                  </span>
                ))}
              </div>
            )}

            <div className="flex items-center justify-between">
              <p className="text-xs text-text-secondary">
                {incomingMessages.length} message{incomingMessages.length !== 1 ? 's' : ''} received
              </p>
              {incomingMessages.length > 0 && (
                <button className="text-xs text-text-secondary hover:text-text-primary" onClick={clearMessages}>
                  Clear
                </button>
              )}
            </div>

            <div className="max-h-[400px] space-y-2 overflow-y-auto">
              {incomingMessages.length === 0 && (
                <div className="rounded border border-border bg-surface p-8 text-center text-sm text-text-secondary">
                  Subscribe to a topic and publish a message to see it here.
                </div>
              )}
              {incomingMessages.map((m, i) => (
                <div
                  key={m.message_id ?? i}
                  className="rounded border border-border bg-surface p-3 transition-all"
                >
                  <div className="flex items-center justify-between text-xs text-text-secondary">
                    <span>{m.topic}</span>
                    <div className="flex items-center gap-2">
                      <span>{m.published_at ? new Date(m.published_at).toLocaleTimeString() : ''}</span>
                      {m.message_id && (
                        <button
                          className="rounded bg-success/20 px-2 py-0.5 text-success hover:bg-success/30"
                          onClick={() => ack(m.message_id!)}
                        >
                          ACK
                        </button>
                      )}
                    </div>
                  </div>
                  <pre className="mt-1 font-mono text-xs text-text-primary overflow-auto max-h-20">
                    {JSON.stringify(m.payload, null, 2)}
                  </pre>
                </div>
              ))}
            </div>
          </>
        )}
      </div>
    </div>
  )
}
