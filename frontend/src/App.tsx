import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  cancelCrawlerTask,
  createCrawlerTask,
  fetchHnFeed,
  fetchTasks,
  fetchWorkersStatus,
  getTaskDownloadUrl,
} from './api';
import {
  ACTIVE_STATUSES,
  type CrawlerTask,
  type HnFeedResponse,
  type TaskStatus,
} from './types';
import { BtcPanel } from './BtcPanel';
import { subscribeServerEvents, useSseConnected } from './events';
import './App.css';

interface UrlField {
  key: number;
  value: string;
}

const POLL_INTERVAL_MS = 2500;

const STATUS_LABELS: Record<TaskStatus, string> = {
  PENDING: 'PENDING（佇列等待）',
  RUNNING: 'RUNNING（執行中）',
  CANCELLING: 'CANCELLING（取消中）',
  COMPLETED: 'COMPLETED（已完成）',
  PARTIAL_SUCCESS: 'PARTIAL_SUCCESS（部分成功）',
  FAILED: 'FAILED（失敗）',
  CANCELLED: 'CANCELLED（已取消）',
};

function formatDateTime(iso: string): string {
  try {
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleString('zh-TW', { hour12: false });
  } catch {
    return iso;
  }
}

export function App() {
  const nextKeyRef = useRef(2);
  const [urlFields, setUrlFields] = useState<UrlField[]>([
    { key: 1, value: '' },
  ]);
  const [submitting, setSubmitting] = useState(false);
  const [formError, setFormError] = useState<string | null>(null);
  const [formNotice, setFormNotice] = useState<string | null>(null);

  const [tasks, setTasks] = useState<CrawlerTask[]>([]);
  const [loadingTasks, setLoadingTasks] = useState(true);
  const [listError, setListError] = useState<string | null>(null);
  const [cancellingIds, setCancellingIds] = useState<Set<string>>(new Set());
  const [expandedIds, setExpandedIds] = useState<Set<string>>(new Set());

  const [hnUseCache, setHnUseCache] = useState(false);
  const [hnFeed, setHnFeed] = useState<HnFeedResponse | null>(null);
  const [loadingHn, setLoadingHn] = useState(true);
  const [hnError, setHnError] = useState<string | null>(null);
  const [onlineWorkers, setOnlineWorkers] = useState<number | null>(null);

  const sseConnected = useSseConnected();

  const hasActiveTasks = useMemo(
    () => tasks.some((t) => ACTIVE_STATUSES.has(t.status)),
    [tasks],
  );

  const loadTasks = useCallback(async () => {
    try {
      const data = await fetchTasks();
      setTasks(data.tasks);
      setListError(null);
      // 當伺服器狀態已不再是 PENDING / RUNNING 時，解除前端取消鎖定紀錄
      setCancellingIds((prev) => {
        if (prev.size === 0) return prev;
        const next = new Set(prev);
        for (const t of data.tasks) {
          if (t.status !== 'PENDING' && t.status !== 'RUNNING') {
            next.delete(t.id);
          }
        }
        return next;
      });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setListError(`無法取得任務狀態：${msg}`);
    } finally {
      setLoadingTasks(false);
    }
  }, []);

  const loadWorkers = useCallback(async () => {
    try {
      const data = await fetchWorkersStatus();
      setOnlineWorkers(data.online_count);
    } catch {
      // Ignore transient errors while checking online workers
    }
  }, []);

  // 初次載入
  useEffect(() => {
    void loadTasks();
    void loadWorkers();
    const timer = window.setInterval(() => {
      void loadWorkers();
    }, 20_000);
    return () => window.clearInterval(timer);
  }, [loadTasks, loadWorkers]);

  const loadHnFeed = useCallback(async (useCacheFlag: boolean) => {
    setLoadingHn(true);
    try {
      const data = await fetchHnFeed(useCacheFlag);
      setHnFeed(data);
      setHnError(null);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setHnError(`無法取得 Hacker News 榜單：${msg}`);
    } finally {
      setLoadingHn(false);
    }
  }, []);

  useEffect(() => {
    void loadHnFeed(hnUseCache);
    return subscribeServerEvents((event) => {
      if (event.type === 'hn') {
        void loadHnFeed(hnUseCache);
      }
    });
  }, [hnUseCache, loadHnFeed]);

  // 訂閱 SSE 即時任務與 Worker 狀態更新；僅在 SSE 斷線且有活躍任務時退回 2.5 秒輪詢備援
  useEffect(() => {
    return subscribeServerEvents((event) => {
      if (event.type === 'task') {
        void loadTasks();
      } else if (event.type === 'workers') {
        void loadWorkers();
      }
    });
  }, [loadTasks, loadWorkers]);

  useEffect(() => {
    if (!hasActiveTasks || sseConnected) {
      return undefined;
    }
    const timer = window.setInterval(() => {
      void loadTasks();
    }, POLL_INTERVAL_MS);
    return () => {
      window.clearInterval(timer);
    };
  }, [hasActiveTasks, sseConnected, loadTasks]);

  const handleAddField = () => {
    const key = nextKeyRef.current++;
    setUrlFields((prev) => [...prev, { key, value: '' }]);
  };

  const handleRemoveField = (key: number) => {
    setUrlFields((prev) => {
      if (prev.length <= 1) {
        return [{ key: prev[0].key, value: '' }];
      }
      return prev.filter((item) => item.key !== key);
    });
  };

  const handleChangeField = (key: number, rawVal: string) => {
    // 支援一次貼上多行網址自動拆分為多個輸入框
    if (rawVal.includes('\n')) {
      const lines = rawVal
        .split(/\r?\n/)
        .map((s) => s.trim())
        .filter(Boolean);
      if (lines.length > 1) {
        setUrlFields((prev) => {
          const result: UrlField[] = [];
          for (const item of prev) {
            if (item.key !== key) {
              result.push(item);
            } else {
              result.push({ key: item.key, value: lines[0] });
              for (let i = 1; i < lines.length; i += 1) {
                result.push({ key: nextKeyRef.current++, value: lines[i] });
              }
            }
          }
          return result;
        });
        return;
      }
    }

    setUrlFields((prev) =>
      prev.map((item) => (item.key === key ? { ...item, value: rawVal } : item)),
    );
  };

  const handleResetFields = () => {
    setUrlFields([{ key: nextKeyRef.current++, value: '' }]);
    setFormError(null);
    setFormNotice(null);
  };

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setFormError(null);
    setFormNotice(null);

    const cleanedUrls = urlFields.map((f) => f.value.trim()).filter(Boolean);
    if (cleanedUrls.length === 0) {
      setFormError('請至少填寫一個 http:// 或 https:// 網址');
      return;
    }

    setSubmitting(true);
    try {
      const created = await createCrawlerTask(cleanedUrls);
      setTasks((prev) => [created, ...prev.filter((t) => t.id !== created.id)]);
      setUrlFields([{ key: nextKeyRef.current++, value: '' }]);
      setFormNotice(
        `已建立任務 ${created.id.slice(0, 8)}（共 ${created.total_urls} 個網址），背景佇列處理中！`,
      );
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setFormError(msg);
    } finally {
      setSubmitting(false);
    }
  };

  const handleCancelTask = async (taskId: string) => {
    if (cancellingIds.has(taskId)) return;

    // 點擊當下立即鎖定按鈕防重複觸發
    setCancellingIds((prev) => new Set(prev).add(taskId));
    try {
      const updated = await cancelCrawlerTask(taskId);
      setTasks((prev) =>
        prev.map((t) => (t.id === updated.id ? updated : t)),
      );
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setListError(`取消任務失敗：${msg}`);
      setCancellingIds((prev) => {
        const next = new Set(prev);
        next.delete(taskId);
        return next;
      });
      void loadTasks();
    }
  };

  const toggleExpand = (taskId: string) => {
    setExpandedIds((prev) => {
      const next = new Set(prev);
      if (next.has(taskId)) {
        next.delete(taskId);
      } else {
        next.add(taskId);
      }
      return next;
    });
  };

  return (
    <main className="app-shell">
      <header className="app-header">
        <div>
          <h1>容器化任務排程與即時數據看板</h1>
          <p className="subtitle">
            前後端分離 · 可擴充 Worker 任務層 · Redis 佇列 / 快取 / Pub-Sub · SSE 即時同步
          </p>
        </div>
        <div className="header-badges">
          <div className="polling-indicator" id="worker-count-badge">
            <span
              className={
                (onlineWorkers ?? 0) > 0 ? 'status-dot active' : 'status-dot idle'
              }
            />
            <span>
              線上 Worker：<strong>{onlineWorkers ?? '…'}</strong> 台
            </span>
          </div>
          <div className="polling-indicator">
            <span
              className={
                sseConnected || hasActiveTasks ? 'status-dot active' : 'status-dot idle'
              }
            />
            <span>
              {sseConnected
                ? 'SSE 即時推播已連線（SQL / Redis 更新自動同步）'
                : hasActiveTasks
                  ? 'SSE 重連中 · 暫以每 2.5 秒輪詢備援'
                  : 'SSE 連線中…'}
            </span>
          </div>
        </div>
      </header>

      <BtcPanel />

      <section className="card">
        <div className="card-title-row">
          <h2>派發背景瀏覽器任務（示範模組：批次網頁純文字擷取）</h2>
          <span className="hint-text">提交後立即進入 Redis 佇列由獨立 Worker 消化，支援一次貼上多行網址</span>
        </div>

        <form onSubmit={handleSubmit} className="url-form">
          <div className="url-list">
            {urlFields.map((field, index) => (
              <div key={field.key} className="url-row">
                <span className="url-index">#{index + 1}</span>
                <input
                  type="url"
                  className="url-input"
                  placeholder="https://example.com"
                  value={field.value}
                  onChange={(e) => handleChangeField(field.key, e.target.value)}
                  aria-label={`網址 #${index + 1}`}
                />
                <button
                  type="button"
                  className="btn btn-icon btn-remove"
                  onClick={() => handleRemoveField(field.key)}
                  title="刪除此欄位"
                  aria-label={`刪除網址 #${index + 1}`}
                >
                  ✕
                </button>
              </div>
            ))}
          </div>

          {formError && <div className="alert alert-error">{formError}</div>}
          {formNotice && <div className="alert alert-success">{formNotice}</div>}

          <div className="form-actions">
            <div className="left-actions">
              <button
                type="button"
                className="btn btn-secondary"
                onClick={handleAddField}
                id="btn-add-url"
              >
                + 新增網址欄位
              </button>
              <button
                type="button"
                className="btn btn-ghost"
                onClick={handleResetFields}
              >
                清空欄位
              </button>
            </div>
            <button
              type="submit"
              className="btn btn-primary"
              disabled={submitting}
              id="btn-submit-task"
            >
              {submitting ? '派發中…' : '派發背景任務'}
            </button>
          </div>
        </form>
      </section>

      <section className="card">
        <div className="card-title-row">
          <h2>任務排程狀態看板 ({tasks.length})</h2>
          <button
            type="button"
            className="btn btn-ghost btn-sm"
            onClick={() => void loadTasks()}
          >
            手動重新整理
          </button>
        </div>

        {listError && <div className="alert alert-error">{listError}</div>}

        {loadingTasks ? (
          <div className="empty-state">載入任務清單中…</div>
        ) : tasks.length === 0 ? (
          <div className="empty-state">目前尚無任何任務，請由上方新增網址開始爬取。</div>
        ) : (
          <div className="task-table-wrap">
            {tasks.map((task) => {
              const processed = task.completed_urls + task.failed_urls;
              const progressPct =
                task.total_urls > 0
                  ? Math.min(100, Math.round((processed / task.total_urls) * 100))
                  : 0;
              const isCancelLocked =
                cancellingIds.has(task.id) || task.status === 'CANCELLING';
              const showCancelBtn =
                task.status === 'PENDING' ||
                task.status === 'RUNNING' ||
                task.status === 'CANCELLING';
              const showDownloadBtn =
                (task.status === 'COMPLETED' ||
                  task.status === 'PARTIAL_SUCCESS') &&
                task.can_download;
              const isExpanded = expandedIds.has(task.id);

              return (
                <article key={task.id} className="task-item">
                  <div className="task-main-row">
                    <div className="task-meta">
                      <div className="task-id-line">
                        <code className="task-id" title={task.id}>
                          {task.id.slice(0, 8)}
                        </code>
                        <span
                          className={`status-badge status-${task.status.toLowerCase()}`}
                        >
                          {STATUS_LABELS[task.status] ?? task.status}
                        </span>
                        <span className="task-time">
                          建立於 {formatDateTime(task.created_at)}
                        </span>
                      </div>

                      <div className="progress-row">
                        <div className="progress-bar">
                          <div
                            className={`progress-fill status-${task.status.toLowerCase()}`}
                            style={{ width: `${progressPct}%` }}
                          />
                        </div>
                        <span className="progress-text">
                          進度：<strong>{processed} / {task.total_urls}</strong>
                          {' '}（成功 {task.completed_urls} · 失敗 {task.failed_urls}）
                        </span>
                      </div>

                      {task.error_message && (
                        <div className="task-error-summary">
                          {task.error_message}
                        </div>
                      )}
                    </div>

                    <div className="task-actions">
                      <button
                        type="button"
                        className="btn btn-ghost btn-sm"
                        onClick={() => toggleExpand(task.id)}
                      >
                        {isExpanded ? '收合明細' : '網址明細'}
                      </button>

                      {showCancelBtn && (
                        <button
                          type="button"
                          className="btn btn-danger btn-sm"
                          disabled={isCancelLocked}
                          onClick={() => void handleCancelTask(task.id)}
                        >
                          {isCancelLocked ? '取消中…' : '取消任務'}
                        </button>
                      )}

                      {showDownloadBtn && (
                        <a
                          href={getTaskDownloadUrl(task.id)}
                          download={`crawl_task_${task.id.slice(0, 8)}.txt`}
                          target="_blank"
                          rel="noreferrer"
                          className="btn btn-success btn-sm"
                        >
                          下載 .txt
                        </a>
                      )}
                    </div>
                  </div>

                  {isExpanded && (
                    <ul className="url-detail-list">
                      {task.urls_json.map((u, idx) => (
                        <li key={`${task.id}-${idx}`} className="url-detail-item">
                          <span
                            className={`mini-badge status-${u.status.toLowerCase()}`}
                          >
                            {u.status}
                          </span>
                          <span className="url-detail-link" title={u.url}>
                            {u.url}
                          </span>
                          {u.error && (
                            <span className="url-detail-err">— {u.error}</span>
                          )}
                        </li>
                      ))}
                    </ul>
                  )}
                </article>
              );
            })}
          </div>
        )}
      </section>

      <section className="card">
        <div className="card-title-row">
          <div>
            <h2>Hacker News 即時熱門榜（每 60 秒 Worker 自動刷新）</h2>
            <p className="hint-text hn-subhint">
              JMeter 壓測端點：
              <code>/api/feed/hn?use_cache={hnUseCache ? 'true' : 'false'}</code>
              {hnFeed && (
                <>
                  {' · '}資料來源：<strong>{hnFeed.source}</strong>
                  {' · '}批次版本：<strong>v{hnFeed.batch_version}</strong>
                  {hnFeed.fetched_at && (
                    <> · 最後刷新：{formatDateTime(hnFeed.fetched_at)}</>
                  )}
                </>
              )}
            </p>
          </div>
          <div className="task-actions">
            <button
              type="button"
              className={hnUseCache ? 'btn btn-ghost btn-sm' : 'btn btn-primary btn-sm'}
              onClick={() => setHnUseCache(false)}
            >
              直擊 PostgreSQL
            </button>
            <button
              type="button"
              className={hnUseCache ? 'btn btn-primary btn-sm' : 'btn btn-ghost btn-sm'}
              onClick={() => setHnUseCache(true)}
            >
              經過 Redis 快取
            </button>
            <button
              type="button"
              className="btn btn-ghost btn-sm"
              onClick={() => void loadHnFeed(hnUseCache)}
            >
              重新讀取
            </button>
          </div>
        </div>

        {hnError && <div className="alert alert-error">{hnError}</div>}

        {loadingHn && !hnFeed ? (
          <div className="empty-state">讀取即時榜單中…</div>
        ) : !hnFeed || hnFeed.items.length === 0 ? (
          <div className="empty-state">
            Worker 正在進行首次 Hacker News 抓取（約需數秒），請稍後點擊「重新讀取」。
          </div>
        ) : (
          <ol className="hn-list">
            {hnFeed.items.slice(0, 10).map((item) => (
              <li key={item.rank} className="hn-item">
                <span className="hn-rank">#{item.rank}</span>
                <div className="hn-body">
                  <div className="hn-title">{item.title}</div>
                  <div className="hn-meta">
                    <span>▲ {item.points} pts</span>
                    <span>· {item.comments_count} comments</span>
                    {item.author && <span>· by {item.author}</span>}
                  </div>
                </div>
              </li>
            ))}
          </ol>
        )}
      </section>
    </main>
  );
}
