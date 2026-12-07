import type {
  BtcCandlesResponse,
  BtcLatestResponse,
  CrawlerTask,
  HnFeedResponse,
  TaskListResponse,
  WorkersStatusResponse,
} from './types';

async function parseErrorDetail(res: Response): Promise<string> {
  try {
    const contentType = res.headers.get('content-type') || '';
    if (contentType.includes('application/json')) {
      const body = (await res.json()) as { detail?: unknown };
      if (typeof body.detail === 'string') {
        return body.detail;
      }
      if (Array.isArray(body.detail) && body.detail.length > 0) {
        const first = body.detail[0] as { msg?: string };
        if (first?.msg) return first.msg;
      }
    }
  } catch {
    // Ignore JSON parse fallback
  }
  return `HTTP ${res.status}`;
}

export async function fetchTasks(): Promise<TaskListResponse> {
  const res = await fetch('/api/tasks?limit=50', {
    headers: { Accept: 'application/json' },
  });
  if (!res.ok) {
    throw new Error(await parseErrorDetail(res));
  }
  return (await res.json()) as TaskListResponse;
}

export async function createCrawlerTask(urls: string[]): Promise<CrawlerTask> {
  const res = await fetch('/api/tasks', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Accept: 'application/json',
    },
    body: JSON.stringify({ urls }),
  });
  if (!res.ok) {
    throw new Error(await parseErrorDetail(res));
  }
  return (await res.json()) as CrawlerTask;
}

export async function cancelCrawlerTask(taskId: string): Promise<CrawlerTask> {
  const res = await fetch(`/api/tasks/${encodeURIComponent(taskId)}/cancel`, {
    method: 'POST',
    headers: { Accept: 'application/json' },
  });
  if (!res.ok) {
    throw new Error(await parseErrorDetail(res));
  }
  return (await res.json()) as CrawlerTask;
}

export function getTaskDownloadUrl(taskId: string): string {
  return `/api/tasks/${encodeURIComponent(taskId)}/download`;
}

export async function fetchHnFeed(useCache: boolean): Promise<HnFeedResponse> {
  const res = await fetch(`/api/feed/hn?use_cache=${useCache ? 'true' : 'false'}&limit=20`, {
    headers: { Accept: 'application/json' },
  });
  if (!res.ok) {
    throw new Error(await parseErrorDetail(res));
  }
  return (await res.json()) as HnFeedResponse;
}

export async function fetchBtcLatest(useCache: boolean): Promise<BtcLatestResponse> {
  const res = await fetch(`/api/btc/latest?use_cache=${useCache ? 'true' : 'false'}`, {
    headers: { Accept: 'application/json' },
  });
  if (!res.ok) {
    throw new Error(await parseErrorDetail(res));
  }
  return (await res.json()) as BtcLatestResponse;
}

export async function fetchBtcCandles(
  useCache: boolean,
  limit = 60,
): Promise<BtcCandlesResponse> {
  const res = await fetch(
    `/api/btc/candles?use_cache=${useCache ? 'true' : 'false'}&limit=${limit}`,
    {
      headers: { Accept: 'application/json' },
    },
  );
  if (!res.ok) {
    throw new Error(await parseErrorDetail(res));
  }
  return (await res.json()) as BtcCandlesResponse;
}

export async function fetchWorkersStatus(): Promise<WorkersStatusResponse> {
  const res = await fetch('/api/workers', {
    headers: { Accept: 'application/json' },
  });
  if (!res.ok) {
    throw new Error(await parseErrorDetail(res));
  }
  return (await res.json()) as WorkersStatusResponse;
}
