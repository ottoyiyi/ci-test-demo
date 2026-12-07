import { useSyncExternalStore } from 'react';

export interface ServerUpdateEvent {
  type: 'btc' | 'hn' | 'task' | string;
  task_id?: string;
  status?: string;
  price?: number;
  exchange?: string;
  batch_version?: number;
}

type EventListener = (event: ServerUpdateEvent) => void;
type StatusListener = () => void;

const eventListeners = new Set<EventListener>();
const statusListeners = new Set<StatusListener>();

let eventSource: EventSource | null = null;
let sseConnected = false;

function setConnected(next: boolean): void {
  if (sseConnected === next) return;
  sseConnected = next;
  for (const listener of statusListeners) {
    listener();
  }
}

function ensureConnection(): void {
  if (eventSource || typeof window === 'undefined') return;

  const es = new EventSource('/api/events');
  eventSource = es;

  es.onopen = () => {
    setConnected(true);
  };

  es.onmessage = (msg) => {
    setConnected(true);
    try {
      const parsed = JSON.parse(msg.data) as ServerUpdateEvent;
      for (const listener of eventListeners) {
        listener(parsed);
      }
    } catch {
      // Ignore non-JSON keepalive frames
    }
  };

  es.onerror = () => {
    setConnected(false);
  };
}

function cleanupIfUnused(): void {
  if (eventListeners.size === 0 && statusListeners.size === 0 && eventSource) {
    eventSource.close();
    eventSource = null;
    sseConnected = false;
  }
}

export function subscribeServerEvents(listener: EventListener): () => void {
  eventListeners.add(listener);
  ensureConnection();
  return () => {
    eventListeners.delete(listener);
    cleanupIfUnused();
  };
}

function subscribeStatus(listener: StatusListener): () => void {
  statusListeners.add(listener);
  ensureConnection();
  return () => {
    statusListeners.delete(listener);
    cleanupIfUnused();
  };
}

function getStatusSnapshot(): boolean {
  return sseConnected;
}

export function useSseConnected(): boolean {
  return useSyncExternalStore(subscribeStatus, getStatusSnapshot);
}
