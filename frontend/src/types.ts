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

export interface HnStoryItem {
  rank: number;
  story_id: string;
  title: string;
  url: string;
  points: number;
  comments_count: number;
  author?: string | null;
}

export interface HnFeedResponse {
  source: string;
  batch_version: number;
  fetched_at?: string | null;
  refresh_interval_seconds: number;
  count: number;
  items: HnStoryItem[];
}

export interface BtcCandleItem {
  candle_time: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  exchange: string;
  fetched_at: string;
}

export interface BtcLatestResponse {
  symbol: string;
  price?: number | null;
  open?: number | null;
  high?: number | null;
  low?: number | null;
  volume?: number | null;
  candle_time?: string | null;
  fetched_at?: string | null;
  exchange?: string | null;
  source: string;
  refresh_interval_seconds: number;
}

export interface BtcCandlesResponse {
  symbol: string;
  source: string;
  exchange?: string | null;
  fetched_at?: string | null;
  refresh_interval_seconds: number;
  count: number;
  candles: BtcCandleItem[];
}

export interface WorkerInfo {
  worker_id: string;
  hostname?: string | null;
  max_concurrent_pages?: number | null;
  started_at?: string | null;
  last_seen?: string | null;
}

export interface WorkersStatusResponse {
  online_count: number;
  workers: WorkerInfo[];
}

export const ACTIVE_STATUSES: ReadonlySet<TaskStatus> = new Set([
  'PENDING',
  'RUNNING',
  'CANCELLING',
]);
