export interface InventoryPayload {
  stock: number;
  orders_count: number;
  version: number;
  error?: string;
}

export interface StoreSnapshot {
  stock: number | null;
  orders_count: number | null;
  version: number;
  statusMsg: string;
  connected: boolean;
}

type Listener = () => void;

let snapshot: StoreSnapshot = {
  stock: null,
  orders_count: null,
  version: 0,
  statusMsg: 'Connecting...',
  connected: false,
};

const listeners = new Set<Listener>();
let eventSource: EventSource | null = null;

function emit(next: StoreSnapshot): void {
  snapshot = next;
  for (const listener of listeners) {
    listener();
  }
}

function applyServerState(data: Partial<InventoryPayload>, statusMsg?: string): void {
  const incomingVersion = typeof data.version === 'number' ? data.version : -1;
  const shouldUpdateNumbers =
    incomingVersion >= snapshot.version &&
    typeof data.stock === 'number' &&
    typeof data.orders_count === 'number';

  emit({
    stock: shouldUpdateNumbers ? data.stock! : snapshot.stock,
    orders_count: shouldUpdateNumbers ? data.orders_count! : snapshot.orders_count,
    version: shouldUpdateNumbers ? incomingVersion : snapshot.version,
    statusMsg: statusMsg ?? snapshot.statusMsg,
    connected: snapshot.connected,
  });
}

async function parseJsonSafe(res: Response): Promise<InventoryPayload> {
  const contentType = res.headers.get('content-type') || '';
  if (!contentType.includes('application/json')) {
    throw new Error(`HTTP ${res.status}`);
  }
  return (await res.json()) as InventoryPayload;
}

async function fetchInitialState(): Promise<void> {
  try {
    const res = await fetch('/api/state');
    if (!res.ok) return;
    const data = await parseJsonSafe(res);
    applyServerState(data, snapshot.statusMsg === 'Connecting...' ? 'Ready' : undefined);
  } catch (err) {
    const message = err instanceof Error ? `${err.name}: ${err.message}` : String(err);
    emit({ ...snapshot, statusMsg: `State err: ${message}` });
  }
}

function connectSSE(): void {
  if (eventSource || typeof window === 'undefined') return;

  const es = new EventSource('/api/stream');
  eventSource = es;

  es.onopen = () => {
    emit({
      ...snapshot,
      connected: true,
      statusMsg: snapshot.statusMsg === 'Connecting...' ? 'Ready' : snapshot.statusMsg,
    });
  };

  es.onmessage = (event) => {
    try {
      const data = JSON.parse(event.data) as InventoryPayload;
      applyServerState(data);
    } catch {
      // Ignore malformed keepalive or non-JSON frames
    }
  };

  es.onerror = () => {
    emit({ ...snapshot, connected: false });
  };
}

function disconnectSSE(): void {
  if (eventSource) {
    eventSource.close();
    eventSource = null;
  }
}

export const store = {
  subscribe(listener: Listener): () => void {
    const isFirst = listeners.size === 0;
    listeners.add(listener);

    if (isFirst) {
      connectSSE();
      void fetchInitialState();
    }

    return () => {
      listeners.delete(listener);
      if (listeners.size === 0) {
        disconnectSSE();
      }
    };
  },

  getSnapshot(): StoreSnapshot {
    return snapshot;
  },
};

export async function placeOrder(): Promise<void> {
  try {
    const res = await fetch('/api/order', { method: 'POST' });
    const data = await parseJsonSafe(res);
    applyServerState(data, res.ok ? 'Order placed' : data.error || 'Out of stock');
  } catch (err) {
    const message = err instanceof Error ? `${err.name}: ${err.message}` : String(err);
    emit({ ...snapshot, statusMsg: `Order err: ${message}` });
  }
}

export async function resetStore(): Promise<void> {
  try {
    const res = await fetch('/api/reset', { method: 'POST' });
    const data = await parseJsonSafe(res);
    applyServerState(data, 'Store reset');
  } catch (err) {
    const message = err instanceof Error ? `${err.name}: ${err.message}` : String(err);
    emit({ ...snapshot, statusMsg: `Reset err: ${message}` });
  }
}
