import { useCallback, useEffect, useRef, useState } from 'react'

export interface WSMessage {
  type: string
  topic?: string
  message_id?: string
  payload?: unknown
  message?: string
  published_at?: string
}

export function useWebSocket(subscriberId?: string) {
  const idRef = useRef(subscriberId || crypto.randomUUID())
  const wsRef = useRef<WebSocket | null>(null)
  const [connected, setConnected] = useState(false)
  const [messages, setMessages] = useState<WSMessage[]>([])

  const connect = useCallback(() => {
    // Don't open a duplicate connection
    const existing = wsRef.current
    if (existing && (existing.readyState === WebSocket.OPEN || existing.readyState === WebSocket.CONNECTING)) {
      return
    }

    const proto = window.location.protocol === 'https:' ? 'wss' : 'ws'
    const url = `${proto}://${window.location.host}/ws?id=${idRef.current}`
    const ws = new WebSocket(url)
    wsRef.current = ws

    ws.onopen = () => setConnected(true)
    ws.onclose = () => {
      setConnected(false)
      wsRef.current = null
    }
    ws.onmessage = (e) => {
      const msg: WSMessage = JSON.parse(e.data)
      setMessages((prev) => [msg, ...prev].slice(0, 200))
    }
  }, [])

  useEffect(() => {
    connect()
    return () => {
      wsRef.current?.close()
      wsRef.current = null
    }
  }, [connect])

  const send = useCallback((msg: Record<string, unknown>) => {
    if (wsRef.current?.readyState === WebSocket.OPEN) {
      wsRef.current.send(JSON.stringify(msg))
    }
  }, [])

  const subscribe = useCallback(
    (topic: string) => {
      send({ type: 'subscribe', topic })
    },
    [send],
  )

  const unsubscribe = useCallback(
    (topic: string) => {
      send({ type: 'unsubscribe', topic })
    },
    [send],
  )

  const ack = useCallback(
    (messageId: string) => {
      send({ type: 'ack', message_id: messageId })
    },
    [send],
  )

  const clearMessages = useCallback(() => setMessages([]), [])

  return { connected, messages, subscribe, unsubscribe, ack, clearMessages, reconnect: connect }
}
