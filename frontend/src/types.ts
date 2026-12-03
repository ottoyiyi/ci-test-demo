export type TaskStatus =
  | 'PENDING'
  | 'RUNNING'
  | 'CANCELLING'
  | 'COMPLETED'
  | 'PARTIAL_SUCCESS'
  | 'FAILED'
  | 'CANCELLED';

export interface UrlItemStatus {
  url: string;
  status: string;
  error?: string | null;
}

export interface CrawlerTask {
  id: string;
  status: TaskStatus;
  total_urls: number;
  completed_urls: number;
  failed_urls: number;
  urls_json: UrlItemStatus[];
  error_message?: string | null;
  can_cancel: boolean;
  can_download: boolean;
  created_at: string;
  updated_at: string;
}

export interface TaskListResponse {
  tasks: CrawlerTask[];
  has_active: boolean;
}

export const ACTIVE_STATUSES: ReadonlySet<TaskStatus> = new Set([
  'PENDING',
  'RUNNING',
  'CANCELLING',
]);
