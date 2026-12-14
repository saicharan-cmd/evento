// API client for the Idempotent Event Processing Engine backend.
//
// By default it uses relative paths (/api/...), which work both with the
// Vite dev proxy and with the nginx proxy in Docker. Set VITE_API_BASE_URL
// (e.g. http://localhost:8000) to talk to a backend on another origin;
// the backend allows that via CORS_ORIGINS.

const BASE = (import.meta.env.VITE_API_BASE_URL as string | undefined)?.replace(/\/$/, '') ?? '';

export interface EventRecord {
  event_id: string;
  event_type: string;
  aggregate_id: string;
  payload: Record<string, unknown>;
  status: string;
  retry_count: number;
  duplicate: boolean;
  result: unknown;
  created_at: string | null;
  updated_at: string | null;
}

export interface EventList {
  total: number;
  limit: number;
  offset: number;
  items: EventRecord[];
}

export interface Metrics {
  events_by_status: Record<string, number>;
  processed: number;
  dead_letter: number;
  outbox_unpublished: number;
}

export interface EventSubmission {
  event_id: string;
  event_type: string;
  aggregate_id: string;
  payload: Record<string, unknown>;
  timestamp: string;
}

export interface ReplayResult {
  matched: number;
  requeued: number;
  skipped_completed: number;
}

export interface ApiResponse<T> {
  status: number;
  data: T;
}

export class NetworkError extends Error {}

const REQUEST_TIMEOUT_MS = 10_000;

async function request<T>(path: string, init?: RequestInit): Promise<ApiResponse<T>> {
  let res: Response;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), REQUEST_TIMEOUT_MS);
  try {
    res = await fetch(`${BASE}${path}`, {
      ...init,
      signal: controller.signal,
      headers: { 'Content-Type': 'application/json', ...(init?.headers ?? {}) },
    });
  } catch (e) {
    if (e instanceof DOMException && e.name === 'AbortError') {
      throw new NetworkError(
        'The backend API took too long to respond (10s timeout). Check that it is running and healthy, then try again.',
      );
    }
    throw new NetworkError(
      'Cannot reach the backend API. Is it running? Start the full stack with `docker compose up --build`, or run the API on port 8000.',
    );
  } finally {
    clearTimeout(timer);
  }
  let data: unknown = null;
  const text = await res.text();
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = { detail: text };
    }
  }
  return { status: res.status, data: data as T };
}

export function detailOf(data: unknown): string {
  if (data && typeof data === 'object' && 'detail' in data) {
    const d = (data as { detail: unknown }).detail;
    if (typeof d === 'string') return d;
    // FastAPI validation errors (422): detail is a list of
    // {loc, msg, type} objects — show readable "field: message" text
    // instead of raw JSON.
    if (Array.isArray(d)) {
      const parts = d.map((item) => {
        if (item && typeof item === 'object') {
          const { loc, msg } = item as { loc?: unknown; msg?: unknown };
          const field = Array.isArray(loc) ? loc.filter((x) => x !== 'body').join('.') : '';
          const message = typeof msg === 'string' ? msg : 'invalid value';
          return field ? `${field}: ${message}` : message;
        }
        return String(item);
      });
      return parts.join('; ') || 'Validation failed.';
    }
    return JSON.stringify(d);
  }
  return 'Unexpected response from the API.';
}

export const api = {
  health: () => request<{ status: string }>('/health'),
  ready: () => request<{ status: string; database?: string }>('/ready'),
  metrics: () => request<Metrics>('/api/v1/metrics'),
  listEvents: (params: { status?: string; event_type?: string; aggregate_id?: string; limit: number; offset: number }) => {
    const q = new URLSearchParams();
    if (params.status) q.set('status', params.status);
    if (params.event_type) q.set('event_type', params.event_type);
    if (params.aggregate_id) q.set('aggregate_id', params.aggregate_id);
    q.set('limit', String(params.limit));
    q.set('offset', String(params.offset));
    return request<EventList>(`/api/v1/events?${q.toString()}`);
  },
  getEvent: (eventId: string) =>
    request<EventRecord>(`/api/v1/events/${encodeURIComponent(eventId)}`),
  getResult: (eventId: string) =>
    request<{ event_id: string; status: string; result: unknown }>(
      `/api/v1/events/${encodeURIComponent(eventId)}/result`,
    ),
  submitEvent: (body: EventSubmission) =>
    request<EventRecord>('/api/v1/events', { method: 'POST', body: JSON.stringify(body) }),
  retryEvent: (eventId: string) =>
    request<{ event_id: string; status: string; detail: string }>(
      `/api/v1/events/${encodeURIComponent(eventId)}/retry`,
      { method: 'POST' },
    ),
  replay: (body: { status?: string; event_type?: string; limit: number }) =>
    request<ReplayResult>('/api/v1/events/replay', { method: 'POST', body: JSON.stringify(body) }),
};
