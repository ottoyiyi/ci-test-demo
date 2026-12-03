import type { CrawlerTask, TaskListResponse } from './types';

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
