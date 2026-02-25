import { CSSProperties, ReactElement, useCallback, useEffect, useRef, useState } from 'react'
import { List, RowComponentProps } from 'react-window'
import { api, Message, DeadLetter } from '../api'

type Tab = 'all' | 'dlq'

const ROW_HEIGHT = 44
const LIST_HEIGHT = 600

const statusBadge = (s: string) => {
  const cls =
    s === 'delivered' ? 'text-success' : s === 'dead' ? 'text-error' : 'text-warning'
  return <span className={`text-xs font-medium ${cls}`}>{s}</span>
}

/* ── Simple JSON syntax highlighting ── */

function highlightJSON(obj: unknown): ReactElement {
  const json = JSON.stringify(obj, null, 2)
  if (!json) return <span>null</span>
  const html = json.replace(
    /("(\\u[a-zA-Z0-9]{4}|\\[^u]|[^\\"])*"(\s*:)?|\b(true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?)/g,
    (match) => {
      let cls = 'text-warning' // number
      if (/^"/.test(match)) {
        cls = /:$/.test(match) ? 'text-accent' : 'text-success' // key vs string
      } else if (/true|false/.test(match)) {
        cls = 'text-accent'
      } else if (/null/.test(match)) {
        cls = 'text-text-secondary'
      }
      return `<span class="${cls}">${match}</span>`
    },
  )
  return <span dangerouslySetInnerHTML={{ __html: html }} />
}

/* ── Delivery timeline ── */

function DeliveryTimeline({ status }: { status: string }) {
  const steps = [
    { label: 'Published', done: true },
    { label: 'Processing', done: status !== 'pending' },
    {
      label: status === 'dead' ? 'Dead' : 'Delivered',
      done: status === 'delivered' || status === 'dead',
      error: status === 'dead',
    },
  ]
  return (
    <div className="flex items-center gap-1">
      {steps.map((step, i) => (
        <div key={step.label} className="flex items-center gap-1">
          <div className="flex flex-col items-center">
            <div
              className={`h-3 w-3 rounded-full border-2 ${
                step.done
                  ? step.error
                    ? 'bg-error border-error'
                    : 'bg-success border-success'
                  : 'border-border bg-transparent'
              }`}
            />
            <span className={`mt-1 text-[10px] ${step.done ? 'text-text-primary' : 'text-text-secondary'}`}>
              {step.label}
            </span>
          </div>
          {i < steps.length - 1 && (
            <div
              className={`h-0.5 w-10 mb-4 ${
                steps[i + 1].done
                  ? steps[i + 1].error
                    ? 'bg-error'
                    : 'bg-success'
                  : 'bg-border'
              }`}
            />
          )}
        </div>
      ))}
    </div>
  )
}

/* ── Side drawer ── */

function MessageDrawer({ message, open, onClose }: { message: Message; open: boolean; onClose: () => void }) {
  const onCloseRef = useRef(onClose)
  onCloseRef.current = onClose

  useEffect(() => {
    const handle = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCloseRef.current()
    }
    document.addEventListener('keydown', handle)
    return () => document.removeEventListener('keydown', handle)
  }, [])

  return (
    <>
      {/* Backdrop */}
      <div
        className={`fixed inset-0 z-40 bg-black/50 transition-opacity duration-300 ${
          open ? 'opacity-100' : 'opacity-0 pointer-events-none'
        }`}
        onClick={onClose}
      />
      {/* Drawer panel */}
      <div
        className={`fixed right-0 top-0 z-50 h-full w-[480px] max-w-[90vw] bg-surface border-l border-border
                     overflow-y-auto transition-transform duration-300 ease-in-out ${
                       open ? 'translate-x-0' : 'translate-x-full'
                     }`}
      >
        {/* Header */}
        <div className="flex items-center justify-between p-6 border-b border-border">
          <h3 className="text-lg font-semibold text-text-primary">Message Details</h3>
          <button
            onClick={onClose}
            className="text-text-secondary hover:text-text-primary text-2xl leading-none"
          >
            &times;
          </button>
        </div>

        {/* Body */}
        <div className="p-6 space-y-6">
          <div>
            <p className="text-xs text-text-secondary mb-1">Message ID</p>
            <p className="font-mono text-sm text-text-primary break-all">{message.message_id}</p>
          </div>

          <div>
            <p className="text-xs text-text-secondary mb-1">Topic</p>
            <p className="text-sm text-text-primary">{message.topic}</p>
          </div>

          <div>
            <p className="text-xs text-text-secondary mb-1">Status</p>
            <div className="mt-0.5">{statusBadge(message.status)}</div>
          </div>

          <div>
            <p className="text-xs text-text-secondary mb-1">Published</p>
            <p className="text-sm text-text-primary">{new Date(message.published_at).toLocaleString()}</p>
          </div>

          {/* Delivery timeline */}
          <div>
            <p className="text-xs text-text-secondary mb-2">Delivery Timeline</p>
            <DeliveryTimeline status={message.status} />
          </div>

          {/* Payload */}
          <div>
            <p className="text-xs text-text-secondary mb-1">Payload</p>
            <pre className="font-mono text-sm bg-bg rounded p-4 overflow-auto text-text-primary">
              {highlightJSON(message.payload)}
            </pre>
          </div>
        </div>
      </div>
    </>
  )
}

/* ── Virtualized row ── */

interface MessageRowProps {
  messages: Message[]
  onSelect: (m: Message) => void
}

function MessageRow(props: RowComponentProps<MessageRowProps>): ReactElement | null {
  const { index, style, messages, onSelect } = props as {
    index: number
    style: CSSProperties
  } & MessageRowProps
  const m = messages[index]
  if (!m) return null
  return (
    <div style={style}>
      <div
        className="flex items-center border-b border-border cursor-pointer hover:bg-white/[0.03] text-sm transition-colors"
        style={{ height: ROW_HEIGHT }}
        onClick={() => onSelect(m)}
      >
        <div className="w-1/4 px-4 font-mono text-xs truncate">{m.message_id.slice(0, 8)}...</div>
        <div className="w-1/4 px-4 truncate">{m.topic}</div>
        <div className="w-1/4 px-4">{statusBadge(m.status)}</div>
        <div className="w-1/4 px-4 text-text-secondary">
          {new Date(m.published_at).toLocaleTimeString()}
        </div>
      </div>
    </div>
  )
}

/* ── Messages page ── */

export default function Messages() {
  const [tab, setTab] = useState<Tab>('all')
  const [messages, setMessages] = useState<Message[]>([])
  const [dlq, setDlq] = useState<DeadLetter[]>([])
  const [statusFilter, setStatusFilter] = useState('')

  // Drawer state
  const [selectedMessage, setSelectedMessage] = useState<Message | null>(null)
  const [drawerOpen, setDrawerOpen] = useState(false)

  const openDrawer = useCallback((m: Message) => {
    setSelectedMessage(m)
    requestAnimationFrame(() => setDrawerOpen(true))
  }, [])

  const closeDrawer = useCallback(() => {
    setDrawerOpen(false)
    setTimeout(() => setSelectedMessage(null), 300)
  }, [])

  const loadMessages = () =>
    api.getMessages({ status: statusFilter || undefined, limit: 100 }).then(setMessages).catch(() => {})
  const loadDlq = () => api.getDeadLetters().then(setDlq).catch(() => {})

  useEffect(() => {
    loadMessages()
    loadDlq()
  }, [statusFilter])

  const handleRetry = async (id: number) => {
    await api.retryDeadLetter(id)
    loadDlq()
    loadMessages()
  }

  return (
    <div className="space-y-4">
      <div className="flex items-center gap-4">
        <div className="flex rounded border border-border overflow-hidden">
          {(['all', 'dlq'] as Tab[]).map((t) => (
            <button
              key={t}
              className={`px-4 py-2 text-sm ${
                tab === t ? 'bg-accent text-white' : 'bg-surface text-text-secondary hover:text-text-primary'
              }`}
              onClick={() => setTab(t)}
            >
              {t === 'all' ? 'All Messages' : 'Dead Letters'}
            </button>
          ))}
        </div>
        {tab === 'all' && (
          <select
            className="rounded border border-border bg-surface px-3 py-2 text-sm text-text-primary outline-none"
            value={statusFilter}
            onChange={(e) => setStatusFilter(e.target.value)}
          >
            <option value="">All Statuses</option>
            <option value="pending">Pending</option>
            <option value="delivered">Delivered</option>
            <option value="dead">Dead</option>
          </select>
        )}
      </div>

      <div className="rounded-lg border border-border bg-surface overflow-hidden">
        {tab === 'all' ? (
          <div>
            <div className="flex border-b border-border text-left text-text-secondary text-sm">
              <div className="w-1/4 px-4 py-3 font-medium">Message ID</div>
              <div className="w-1/4 px-4 py-3 font-medium">Topic</div>
              <div className="w-1/4 px-4 py-3 font-medium">Status</div>
              <div className="w-1/4 px-4 py-3 font-medium">Published</div>
            </div>
            {messages.length === 0 ? (
              <div className="px-4 py-8 text-center text-text-secondary text-sm">
                No messages found.
              </div>
            ) : (
              <List
                style={{ height: Math.min(LIST_HEIGHT, messages.length * ROW_HEIGHT) }}
                rowComponent={MessageRow}
                rowCount={messages.length}
                rowHeight={ROW_HEIGHT}
                rowProps={{ messages, onSelect: openDrawer }}
                overscanCount={10}
              />
            )}
          </div>
        ) : (
          <table className="w-full text-sm">
            <thead>
              <tr className="border-b border-border text-left text-text-secondary">
                <th className="px-4 py-3 font-medium">Message ID</th>
                <th className="px-4 py-3 font-medium">Topic</th>
                <th className="px-4 py-3 font-medium">Subscriber</th>
                <th className="px-4 py-3 font-medium">Attempts</th>
                <th className="px-4 py-3 font-medium"></th>
              </tr>
            </thead>
            <tbody>
              {dlq.length === 0 && (
                <tr>
                  <td colSpan={5} className="px-4 py-8 text-center text-text-secondary">
                    No dead letters. All deliveries healthy.
                  </td>
                </tr>
              )}
              {dlq.map((d) => (
                <tr key={d.id} className="border-b border-border last:border-0">
                  <td className="px-4 py-3 font-mono text-xs">{d.message_id.slice(0, 8)}...</td>
                  <td className="px-4 py-3">{d.topic}</td>
                  <td className="px-4 py-3 font-mono text-xs">{d.subscriber_id.slice(0, 8)}...</td>
                  <td className="px-4 py-3 text-error">{d.attempts}</td>
                  <td className="px-4 py-3 text-right">
                    <button
                      className="rounded bg-accent px-3 py-1 text-xs text-white hover:bg-accent-hover"
                      onClick={() => handleRetry(d.id)}
                    >
                      Retry
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>

      {/* Side drawer */}
      {selectedMessage && (
        <MessageDrawer message={selectedMessage} open={drawerOpen} onClose={closeDrawer} />
      )}
    </div>
  )
}
