import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  cancelCrawlerTask,
  createCrawlerTask,
  fetchTasks,
  getTaskDownloadUrl,
} from './api';
import { ACTIVE_STATUSES, type CrawlerTask, type TaskStatus } from './types';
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

  // 初次載入
  useEffect(() => {
    void loadTasks();
  }, [loadTasks]);

  // 條件式輪詢 (Conditional Polling)：僅當畫面存在 PENDING / RUNNING / CANCELLING 任務時每 2.5 秒輪詢
  useEffect(() => {
    if (!hasActiveTasks) {
      return undefined;
    }
    const timer = window.setInterval(() => {
      void loadTasks();
    }, POLL_INTERVAL_MS);
    return () => {
      window.clearInterval(timer);
    };
  }, [hasActiveTasks, loadTasks]);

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
          <h1>Playwright 非同步純文字爬蟲系統</h1>
          <p className="subtitle">
            前後端非阻塞佇列 · 佇列中與執行中即時取消 · 隔離 Context 與串流純文字輸出
          </p>
        </div>
        <div className="polling-indicator">
          <span
            className={
              hasActiveTasks ? 'status-dot active' : 'status-dot idle'
            }
          />
          <span>
            {hasActiveTasks
              ? '自動輪詢更新中（每 2.5 秒）'
              : '無進行中任務（已自動停止輪詢）'}
          </span>
        </div>
      </header>

      <section className="card">
        <div className="card-title-row">
          <h2>新增爬蟲任務</h2>
          <span className="hint-text">支援單筆新增或直接貼上多行網址</span>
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
              {submitting ? '送出中…' : '提交背景爬蟲任務'}
            </button>
          </div>
        </form>
      </section>

      <section className="card">
        <div className="card-title-row">
          <h2>任務狀態看板 ({tasks.length})</h2>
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
    </main>
  );
}
