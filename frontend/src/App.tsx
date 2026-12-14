import { useCallback, useEffect, useRef, useState } from 'react';
import {
  api,
  detailOf,
  NetworkError,
  type EventRecord,
  type EventSubmission,
  type Metrics,
  type ReplayResult,
} from './api';

const STATUSES = ['RECEIVED', 'PENDING', 'PROCESSING', 'COMPLETED', 'FAILED', 'RETRYING', 'DEAD_LETTER'];
const RETRYABLE = new Set(['FAILED', 'DEAD_LETTER', 'RETRYING']);
const PAGE_SIZE = 20;
const EVENT_TYPE_RE = /^[A-Z][A-Z0-9_]{0,127}$/;

const PRESETS: Record<string, { aggregate: string; payload: Record<string, unknown> }> = {
  PAYMENT_COMPLETED: {
    aggregate: 'order_123',
    payload: { user_id: 'user_123', amount: 1000, currency: 'INR' },
  },
  ORDER_CREATED: {
    aggregate: 'order_456',
    payload: { user_id: 'user_123', total: 2499, currency: 'INR', items: 3 },
  },
};

function newEventId(): string {
  return `evt_${Math.random().toString(36).slice(2, 10)}${Date.now().toString(36)}`;
}

type Health = 'unknown' | 'online' | 'not-ready' | 'offline';
type Notice = { kind: 'success' | 'duplicate' | 'error' | 'info'; text: string } | null;

export default function App() {
  const [health, setHealth] = useState<Health>('unknown');
  const [metrics, setMetrics] = useState<Metrics | null>(null);
  const [events, setEvents] = useState<EventRecord[]>([]);
  const [total, setTotal] = useState(0);
  const [loading, setLoading] = useState(true);
  const [listError, setListError] = useState<string | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(true);
  const [notice, setNotice] = useState<Notice>(null);

  // Filters + pagination
  const [fStatus, setFStatus] = useState('');
  const [fType, setFType] = useState('');
  const [fAggregate, setFAggregate] = useState('');
  const [offset, setOffset] = useState(0);

  // Submit form
  const [eventType, setEventType] = useState('PAYMENT_COMPLETED');
  const [customType, setCustomType] = useState('');
  const [typeError, setTypeError] = useState<string | null>(null);
  const [eventId, setEventId] = useState(newEventId);
  const [aggregateId, setAggregateId] = useState(PRESETS.PAYMENT_COMPLETED.aggregate);
  const [payloadText, setPayloadText] = useState(
    JSON.stringify(PRESETS.PAYMENT_COMPLETED.payload, null, 2),
  );
  const [payloadError, setPayloadError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);
  const [lastSubmitted, setLastSubmitted] = useState<EventSubmission | null>(null);

  // Detail panel
  const [selected, setSelected] = useState<EventRecord | null>(null);
  const [selectedResult, setSelectedResult] = useState<unknown>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [retryingId, setRetryingId] = useState<string | null>(null);

  // Replay panel (limit kept as text so clearing the field doesn't become 0/NaN)
  const [replayStatus, setReplayStatus] = useState('');
  const [replayType, setReplayType] = useState('');
  const [replayLimit, setReplayLimit] = useState('100');
  const [replayError, setReplayError] = useState<string | null>(null);
  const [replayResult, setReplayResult] = useState<ReplayResult | null>(null);
  const [replaying, setReplaying] = useState(false);

  const filtersRef = useRef({ fStatus, fType, fAggregate, offset });
  filtersRef.current = { fStatus, fType, fAggregate, offset };
  const selectedRef = useRef<EventRecord | null>(null);
  selectedRef.current = selected;
  // Sequence guards: a slow earlier request must not overwrite newer state.
  const refreshSeq = useRef(0);
  const detailSeq = useRef(0);

  const refresh = useCallback(async (silent = false, offsetOverride?: number) => {
    const seq = ++refreshSeq.current;
    const isCurrent = () => seq === refreshSeq.current;
    if (!silent) setLoading(true);
    try {
      const [h, r] = await Promise.allSettled([api.health(), api.ready()]);
      if (!isCurrent()) return;
      if (h.status === 'rejected') {
        setHealth('offline');
        setListError('Backend is offline. Start it with `docker compose up --build` (or run the API on port 8000), then this page will connect automatically.');
        return;
      }
      setHealth(r.status === 'fulfilled' && r.value.status === 200 ? 'online' : 'not-ready');

      const f = filtersRef.current;
      const usedOffset = offsetOverride ?? f.offset;
      const [m, list] = await Promise.allSettled([
        api.metrics(),
        api.listEvents({
          status: f.fStatus || undefined,
          event_type: f.fType.trim() || undefined,
          aggregate_id: f.fAggregate.trim() || undefined,
          limit: PAGE_SIZE,
          offset: usedOffset,
        }),
      ]);
      if (!isCurrent()) return;
      if (m.status === 'fulfilled' && m.value.status === 200) setMetrics(m.value.data);
      if (list.status === 'fulfilled' && list.value.status === 200) {
        const { items, total: newTotal } = list.value.data;
        setTotal(newTotal);
        setListError(null);
        if (newTotal > 0 && usedOffset >= newTotal) {
          // Page no longer exists (filters changed / events moved on):
          // jump to the last valid page instead of showing an empty list.
          setOffset(Math.floor((newTotal - 1) / PAGE_SIZE) * PAGE_SIZE);
          return;
        }
        setEvents(items);
        // Keep an open detail panel in sync with auto-refresh.
        const sel = selectedRef.current;
        if (sel) {
          const row = items.find((e) => e.event_id === sel.event_id);
          if (row) {
            setSelected((prev) =>
              prev && prev.event_id === row.event_id ? { ...row, result: prev.result } : prev,
            );
          }
        }
      } else if (list.status === 'fulfilled') {
        setListError(detailOf(list.value.data));
      } else {
        setListError(
          list.reason instanceof NetworkError
            ? list.reason.message
            : 'Failed to load events from the API.',
        );
      }
    } catch (e) {
      if (!isCurrent()) return;
      setHealth('offline');
      setListError(e instanceof NetworkError ? e.message : 'Failed to load data from the API.');
    } finally {
      if (!silent && isCurrent()) setLoading(false);
    }
  }, []);

  // Status filter + pagination refresh immediately.
  useEffect(() => {
    void refresh();
  }, [refresh, fStatus, offset]);

  // Text filters are debounced (previously every keystroke fired a request,
  // and the aggregate filter only refreshed on blur with a stale offset).
  const firstTextFilterRun = useRef(true);
  useEffect(() => {
    if (firstTextFilterRun.current) {
      firstTextFilterRun.current = false;
      return;
    }
    const t = setTimeout(() => {
      setOffset(0);
      void refresh(false, 0);
    }, 400);
    return () => clearTimeout(t);
  }, [fType, fAggregate, refresh]);

  useEffect(() => {
    if (!autoRefresh) return;
    const t = setInterval(() => void refresh(true), 5000);
    return () => clearInterval(t);
  }, [autoRefresh, refresh]);

  function applyPreset(type: string) {
    setEventType(type);
    setTypeError(null);
    const preset = PRESETS[type];
    if (preset) {
      setAggregateId(preset.aggregate);
      setPayloadText(JSON.stringify(preset.payload, null, 2));
      setPayloadError(null);
    }
  }

  async function sendEvent(body: EventSubmission) {
    if (submitting) return;
    setSubmitting(true);
    setNotice(null);
    try {
      const res = await api.submitEvent(body);
      if (res.status === 201) {
        setNotice({ kind: 'success', text: `201 Created — event ${body.event_id} accepted and queued via the outbox.` });
        setLastSubmitted(body);
      } else if (res.status === 200) {
        setNotice({
          kind: 'duplicate',
          text: `200 Duplicate — ${body.event_id} was already received. Stored result returned; the business operation did NOT run again.`,
        });
        setLastSubmitted(body);
      } else if (res.status === 409) {
        setNotice({ kind: 'error', text: `409 Conflict — ${detailOf(res.data)}` });
      } else if (res.status === 429) {
        setNotice({ kind: 'error', text: '429 Too Many Requests — rate limit hit. Wait a few seconds and try again.' });
      } else {
        setNotice({ kind: 'error', text: `${res.status} — ${detailOf(res.data)}` });
      }
    } catch (e) {
      setNotice({ kind: 'error', text: e instanceof NetworkError ? e.message : 'Submission failed.' });
    } finally {
      setSubmitting(false);
      void refresh(true);
    }
  }

  function handleSubmit(ev: React.FormEvent) {
    ev.preventDefault();
    let payload: Record<string, unknown>;
    try {
      const parsed: unknown = JSON.parse(payloadText);
      if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
        throw new Error('Payload must be a JSON object, e.g. {"amount": 1000}.');
      }
      payload = parsed as Record<string, unknown>;
      setPayloadError(null);
    } catch (e) {
      setPayloadError(e instanceof Error ? e.message : 'Invalid JSON.');
      return;
    }
    const type = eventType === 'CUSTOM' ? customType.trim().toUpperCase() : eventType;
    if (!EVENT_TYPE_RE.test(type)) {
      setTypeError('Enter an event type in UPPER_SNAKE_CASE, e.g. USER_REGISTERED.');
      return;
    }
    setTypeError(null);
    if (!eventId.trim() || !aggregateId.trim()) {
      setNotice({ kind: 'error', text: 'Event ID and Aggregate ID are both required.' });
      return;
    }
    void sendEvent({
      event_id: eventId.trim(),
      event_type: type,
      aggregate_id: aggregateId.trim(),
      payload,
      timestamp: new Date().toISOString(),
    });
  }

  function formatPayload() {
    try {
      const parsed: unknown = JSON.parse(payloadText);
      setPayloadText(JSON.stringify(parsed, null, 2));
      setPayloadError(null);
    } catch (e) {
      setPayloadError(e instanceof Error ? e.message : 'Invalid JSON.');
    }
  }

  async function openDetail(event: EventRecord) {
    const seq = ++detailSeq.current;
    setSelected(event);
    setSelectedResult(event.result ?? null);
    setDetailLoading(true);
    try {
      const [detail, result] = await Promise.allSettled([
        api.getEvent(event.event_id),
        api.getResult(event.event_id),
      ]);
      if (seq !== detailSeq.current) return; // a newer click / close won
      if (detail.status === 'fulfilled' && detail.value.status === 200) {
        setSelected(detail.value.data);
      }
      if (result.status === 'fulfilled' && result.value.status === 200) {
        setSelectedResult(result.value.data.result);
      } else {
        setSelectedResult(null);
      }
    } finally {
      if (seq === detailSeq.current) setDetailLoading(false);
    }
  }

  function closeDetail() {
    detailSeq.current += 1;
    setSelected(null);
    setSelectedResult(null);
    setDetailLoading(false);
  }

  async function handleRetry(eventIdToRetry: string) {
    if (retryingId) return;
    setRetryingId(eventIdToRetry);
    try {
      const res = await api.retryEvent(eventIdToRetry);
      if (res.status === 200) {
        setNotice({ kind: 'info', text: `Retry: ${res.data.detail} (${eventIdToRetry} → ${res.data.status})` });
      } else {
        setNotice({ kind: 'error', text: `${res.status} — ${detailOf(res.data)}` });
      }
    } catch (e) {
      setNotice({ kind: 'error', text: e instanceof NetworkError ? e.message : 'Retry failed.' });
    } finally {
      setRetryingId(null);
      void refresh(true);
    }
  }

  async function handleReplay(ev: React.FormEvent) {
    ev.preventDefault();
    const limit = Number(replayLimit);
    if (!Number.isInteger(limit) || limit < 1 || limit > 1000) {
      setReplayError('Limit must be a whole number between 1 and 1000.');
      return;
    }
    setReplayError(null);
    setReplaying(true);
    setReplayResult(null);
    try {
      const res = await api.replay({
        status: replayStatus || undefined,
        event_type: replayType.trim().toUpperCase() || undefined,
        limit,
      });
      if (res.status === 200) {
        setReplayResult(res.data);
        setNotice({
          kind: 'info',
          text: `Replay done — matched ${res.data.matched}, requeued ${res.data.requeued}, skipped completed ${res.data.skipped_completed} (no duplicate effects).`,
        });
      } else {
        setNotice({ kind: 'error', text: `${res.status} — ${detailOf(res.data)}` });
      }
    } catch (e) {
      setNotice({ kind: 'error', text: e instanceof NetworkError ? e.message : 'Replay failed.' });
    } finally {
      setReplaying(false);
      void refresh(true);
    }
  }

  function clearFilters() {
    setFStatus('');
    setFType('');
    setFAggregate('');
    setOffset(0);
  }

  const hasFilters = Boolean(fStatus || fType || fAggregate);
  const totalEvents = metrics
    ? Object.values(metrics.events_by_status).reduce((a, b) => a + b, 0)
    : null;
  const pages = Math.max(1, Math.ceil(total / PAGE_SIZE));
  const page = Math.min(pages, Math.floor(offset / PAGE_SIZE) + 1);

  return (
    <div className="app">
      <header className="header">
        <div>
          <h1>Evento</h1>
          <p className="tagline">Directly connected to events</p>
          <p className="subtitle">
            Idempotent Event Processing Engine · At-least-once delivery · effectively-once business effects · FastAPI + Kafka + PostgreSQL
          </p>
        </div>
        <div className={`health health-${health}`} title="API health / readiness">
          <span className="dot" />
          {health === 'online' && 'API online · DB ready'}
          {health === 'not-ready' && 'API online · DB not ready'}
          {health === 'offline' && 'Backend offline'}
          {health === 'unknown' && 'Checking API…'}
        </div>
      </header>

      <div className="pipeline" aria-label="Processing pipeline">
        {['REST API', 'Event + Outbox', 'Kafka Relay', 'Consumer', 'Handler', 'PostgreSQL'].map(
          (step, i, arr) => (
            <span key={step} className="pipeline-step-wrap">
              <span className="pipeline-step">{step}</span>
              {i < arr.length - 1 && <span className="pipeline-arrow">→</span>}
            </span>
          ),
        )}
      </div>

      {health === 'offline' && (
        <div className="banner banner-error" role="alert">
          <span>
            The backend API is not reachable, so live data can't load. Start the full stack with{' '}
            <code>docker compose up --build</code> from the project root — this dashboard will connect
            automatically once the API is up.
          </span>
        </div>
      )}

      <div aria-live="polite">
        {notice && (
          <div className={`banner banner-${notice.kind}`} role={notice.kind === 'error' ? 'alert' : 'status'}>
            <span>{notice.text}</span>
            <button
              type="button"
              className="banner-dismiss"
              aria-label="Dismiss message"
              onClick={() => setNotice(null)}
            >
              ×
            </button>
          </div>
        )}
      </div>

      <section className="cards">
        <div className="card">
          <span className="card-label">Total events</span>
          <span className="card-value">{totalEvents ?? '—'}</span>
        </div>
        <div className="card">
          <span className="card-label">Processed (idempotency records)</span>
          <span className="card-value">{metrics?.processed ?? '—'}</span>
        </div>
        <div className="card">
          <span className="card-label">Dead letter</span>
          <span className="card-value">{metrics?.dead_letter ?? '—'}</span>
        </div>
        <div className="card">
          <span className="card-label">Outbox unpublished</span>
          <span className="card-value">{metrics?.outbox_unpublished ?? '—'}</span>
        </div>
      </section>

      {metrics && (
        <div className="status-chips" aria-label="Filter events by status">
          {STATUSES.map((s) => (
            <button
              type="button"
              key={s}
              aria-pressed={fStatus === s}
              className={`chip ${fStatus === s ? 'chip-active' : ''}`}
              onClick={() => {
                setFStatus(fStatus === s ? '' : s);
                setOffset(0);
              }}
            >
              {s}: {metrics.events_by_status[s] ?? 0}
            </button>
          ))}
        </div>
      )}

      <main className="layout">
        <section className="panel">
          <h2>Submit event</h2>
          <form onSubmit={handleSubmit}>
            <label>
              Event type
              <select
                value={eventType}
                onChange={(e) => applyPreset(e.target.value)}
                disabled={submitting}
              >
                <option value="PAYMENT_COMPLETED">PAYMENT_COMPLETED</option>
                <option value="ORDER_CREATED">ORDER_CREATED</option>
                <option value="CUSTOM">Custom…</option>
              </select>
            </label>
            {eventType === 'CUSTOM' && (
              <>
                <label>
                  Custom event type
                  <input
                    value={customType}
                    onChange={(e) => {
                      setCustomType(e.target.value.toUpperCase());
                      setTypeError(null);
                    }}
                    placeholder="e.g. USER_REGISTERED"
                    autoComplete="off"
                    aria-invalid={Boolean(typeError)}
                  />
                </label>
                {typeError && <p className="field-error">{typeError}</p>}
              </>
            )}
            <label>
              Event ID (idempotency key)
              <span className="inline">
                <input
                  value={eventId}
                  onChange={(e) => setEventId(e.target.value)}
                  required
                  autoComplete="off"
                />
                <button type="button" disabled={submitting} onClick={() => setEventId(newEventId())}>
                  Generate
                </button>
              </span>
            </label>
            <label>
              Aggregate ID
              <input
                value={aggregateId}
                onChange={(e) => setAggregateId(e.target.value)}
                required
                autoComplete="off"
              />
            </label>
            <label>
              Payload (JSON)
              <textarea
                rows={7}
                value={payloadText}
                onChange={(e) => {
                  setPayloadText(e.target.value);
                  setPayloadError(null);
                }}
                spellCheck={false}
                aria-invalid={Boolean(payloadError)}
              />
            </label>
            {payloadError && <p className="field-error">{payloadError}</p>}
            <div className="actions">
              <button type="submit" className="primary" disabled={submitting}>
                {submitting ? 'Sending…' : 'Submit event'}
              </button>
              <button
                type="button"
                disabled={!lastSubmitted || submitting}
                title={
                  lastSubmitted
                    ? `Resubmit ${lastSubmitted.event_id} exactly as sent`
                    : 'Submit an event first, then resend it to prove duplicate handling'
                }
                onClick={() => lastSubmitted && void sendEvent(lastSubmitted)}
              >
                Send duplicate
              </button>
              <button type="button" className="quiet" onClick={formatPayload}>
                Format JSON
              </button>
            </div>
            <div className="hint how-it-works">
              <p>
                <strong>Why it works:</strong> Kafka delivers at least once, so the same event can
                arrive twice. Evento makes the business effect happen only once — a duplicate
                payment never creates a second ledger entry.
              </p>
              <p>
                <strong>How it works:</strong> every event has a unique Event ID. The first submit
                (201) is saved in PostgreSQL with a transactional outbox, published to Kafka, and
                processed by the worker. “Send duplicate” returns 200 with the stored result
                instead of processing again. Same Event ID with a changed payload is rejected
                with 409.
              </p>
              {lastSubmitted && (
                <p>
                  Last submitted: <code>{lastSubmitted.event_id}</code>
                </p>
              )}
            </div>
          </form>

          <h2 className="panel-subtitle">Replay events</h2>
          <form onSubmit={handleReplay}>
            <label>
              Status
              <select
                value={replayStatus}
                onChange={(e) => setReplayStatus(e.target.value)}
                disabled={replaying}
              >
                <option value="">Any status</option>
                {STATUSES.map((s) => (
                  <option key={s} value={s}>
                    {s}
                  </option>
                ))}
              </select>
            </label>
            <p className="hint hint-tight">
              Completed events are always skipped, so replay never duplicates a business effect.
            </p>
            <label>
              Event type (optional)
              <input
                value={replayType}
                onChange={(e) => setReplayType(e.target.value.toUpperCase())}
                placeholder="PAYMENT_COMPLETED"
                autoComplete="off"
              />
            </label>
            <label>
              Limit
              <input
                type="number"
                min={1}
                max={1000}
                step={1}
                inputMode="numeric"
                value={replayLimit}
                onChange={(e) => {
                  setReplayLimit(e.target.value);
                  setReplayError(null);
                }}
                aria-invalid={Boolean(replayError)}
              />
            </label>
            {replayError && <p className="field-error">{replayError}</p>}
            <button type="submit" disabled={replaying}>
              {replaying ? 'Replaying…' : 'Replay'}
            </button>
            {replayResult && (
              <p className="hint">
                Matched {replayResult.matched} · requeued {replayResult.requeued} · skipped
                completed {replayResult.skipped_completed}
              </p>
            )}
          </form>
        </section>

        <section className="panel panel-wide" aria-busy={loading}>
          <div className="panel-head">
            <h2>Events</h2>
            <label className="toggle">
              <input
                type="checkbox"
                checked={autoRefresh}
                onChange={(e) => setAutoRefresh(e.target.checked)}
              />
              Auto-refresh (5s)
            </label>
            <button type="button" disabled={loading} onClick={() => void refresh()}>
              {loading ? 'Refreshing…' : 'Refresh'}
            </button>
          </div>

          <div className="filters">
            <label className="filter-field">
              Status
              <select
                value={fStatus}
                onChange={(e) => {
                  setFStatus(e.target.value);
                  setOffset(0);
                }}
              >
                <option value="">All statuses</option>
                {STATUSES.map((s) => (
                  <option key={s} value={s}>
                    {s}
                  </option>
                ))}
              </select>
            </label>
            <label className="filter-field">
              Event type
              <input
                value={fType}
                onChange={(e) => setFType(e.target.value.toUpperCase())}
                placeholder="e.g. PAYMENT_COMPLETED"
                autoComplete="off"
              />
            </label>
            <label className="filter-field">
              Aggregate ID
              <input
                value={fAggregate}
                onChange={(e) => setFAggregate(e.target.value)}
                placeholder="e.g. order_123"
                autoComplete="off"
              />
            </label>
          </div>
          {hasFilters && (
            <button type="button" className="quiet clear-filters" onClick={clearFilters}>
              Clear filters
            </button>
          )}

          {loading && events.length === 0 && <p className="state">Loading events…</p>}
          {!loading && listError && health !== 'offline' && (
            <p className="state state-error">{listError}</p>
          )}
          {!loading && !listError && events.length === 0 && (
            <p className="state">
              {hasFilters
                ? 'No events match these filters. Try clearing them.'
                : 'No events yet. Submit one from the form to see it flow through the pipeline.'}
            </p>
          )}

          {events.length > 0 && (
            <>
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      <th>Event ID</th>
                      <th>Type</th>
                      <th>Aggregate</th>
                      <th>Status</th>
                      <th>Retries</th>
                      <th>Created</th>
                      <th>
                        <span className="sr-only">Actions</span>
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {events.map((e) => (
                      <tr
                        key={e.event_id}
                        className={selected?.event_id === e.event_id ? 'row-selected' : ''}
                        onClick={() => void openDetail(e)}
                      >
                        <td className="mono">
                          <button
                            type="button"
                            className="link-button mono"
                            onClick={(ev) => {
                              ev.stopPropagation();
                              void openDetail(e);
                            }}
                          >
                            {e.event_id}
                          </button>
                        </td>
                        <td>{e.event_type}</td>
                        <td className="mono">{e.aggregate_id}</td>
                        <td>
                          <span className={`status status-${e.status}`}>{e.status}</span>
                        </td>
                        <td>{e.retry_count}</td>
                        <td>{e.created_at ? new Date(e.created_at).toLocaleString() : '—'}</td>
                        <td>
                          {RETRYABLE.has(e.status) && (
                            <button
                              type="button"
                              disabled={retryingId !== null}
                              onClick={(ev) => {
                                ev.stopPropagation();
                                void handleRetry(e.event_id);
                              }}
                            >
                              {retryingId === e.event_id ? 'Retrying…' : 'Retry'}
                            </button>
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              <div className="pagination">
                <button
                  type="button"
                  disabled={offset === 0 || loading}
                  onClick={() => setOffset(Math.max(0, offset - PAGE_SIZE))}
                >
                  ← Prev
                </button>
                <span>
                  Page {page} of {pages} · {total} events
                </span>
                <button
                  type="button"
                  disabled={offset + PAGE_SIZE >= total || loading}
                  onClick={() => setOffset(offset + PAGE_SIZE)}
                >
                  Next →
                </button>
              </div>
            </>
          )}

          {selected && (
            <div className="detail">
              <div className="panel-head">
                <h3>
                  {selected.event_id}{' '}
                  <span className={`status status-${selected.status}`}>{selected.status}</span>
                </h3>
                {RETRYABLE.has(selected.status) && (
                  <button
                    type="button"
                    disabled={retryingId !== null}
                    onClick={() => void handleRetry(selected.event_id)}
                  >
                    {retryingId === selected.event_id ? 'Retrying…' : 'Retry event'}
                  </button>
                )}
                <button type="button" onClick={closeDetail}>
                  Close
                </button>
              </div>
              {detailLoading && <p className="state">Loading detail…</p>}
              <h4>Event</h4>
              <pre>{JSON.stringify(selected, null, 2)}</pre>
              <h4>Processing result</h4>
              {selectedResult ? (
                <pre>{JSON.stringify(selectedResult, null, 2)}</pre>
              ) : (
                <p className="state">No result yet — the event has not completed processing.</p>
              )}
            </div>
          )}
        </section>
      </main>
    </div>
  );
}
