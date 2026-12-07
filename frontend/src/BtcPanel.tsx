import { useCallback, useEffect, useState } from 'react';
import { fetchBtcCandles, fetchBtcLatest } from './api';
import { subscribeServerEvents } from './events';
import type {
  BtcCandleItem,
  BtcCandlesResponse,
  BtcLatestResponse,
} from './types';

function formatUsd(val: number | null | undefined): string {
  if (val === null || val === undefined || Number.isNaN(val)) return '--';
  return val.toLocaleString('en-US', {
    style: 'currency',
    currency: 'USD',
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  });
}

function formatTimeShort(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString('zh-TW', {
    hour12: false,
    hour: '2-digit',
    minute: '2-digit',
  });
}

function formatDateTime(iso: string | null | undefined): string {
  if (!iso) return '--';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleString('zh-TW', { hour12: false });
}

interface CandlestickChartProps {
  candles: BtcCandleItem[];
}

function CandlestickChart({ candles }: CandlestickChartProps) {
  const [hoveredIdx, setHoveredIdx] = useState<number | null>(null);

  if (candles.length === 0) {
    return (
      <div className="empty-state">
        Worker 正在抓取首次 BTC/USD 1 分鐘 K 線資料（約需數秒），請稍後點擊「重新整理」。
      </div>
    );
  }

  const width = 640;
  const height = 260;
  const padLeft = 12;
  const padRight = 72;
  const padTop = 16;
  const padBottom = 28;
  const plotW = width - padLeft - padRight;
  const plotH = height - padTop - padBottom;

  const rawMin = Math.min(...candles.map((c) => c.low));
  const rawMax = Math.max(...candles.map((c) => c.high));
  const span = Math.max(rawMax - rawMin, rawMax * 0.0005, 1);
  const minPrice = rawMin - span * 0.08;
  const maxPrice = rawMax + span * 0.08;
  const priceRange = maxPrice - minPrice;

  const yForPrice = (p: number) =>
    padTop + ((maxPrice - p) / priceRange) * plotH;

  const slotW = plotW / candles.length;
  const bodyW = Math.max(2, Math.min(10, slotW * 0.65));

  const yTicks = [0, 0.25, 0.5, 0.75, 1].map((t) => {
    const price = maxPrice - t * priceRange;
    return { y: padTop + t * plotH, price };
  });

  const xLabelStep = Math.max(1, Math.floor(candles.length / 5));
  const activeCandle =
    hoveredIdx !== null ? candles[hoveredIdx] : candles[candles.length - 1];

  return (
    <div className="btc-chart-box">
      <div className="btc-ohlc-bar">
        <span>時間：{formatTimeShort(activeCandle.candle_time)}</span>
        <span>開：{formatUsd(activeCandle.open)}</span>
        <span>高：{formatUsd(activeCandle.high)}</span>
        <span>低：{formatUsd(activeCandle.low)}</span>
        <span>收：{formatUsd(activeCandle.close)}</span>
      </div>

      <svg
        viewBox={`0 0 ${width} ${height}`}
        className="btc-svg"
        role="img"
        aria-label="BTC/USD 1 分鐘 K 線圖"
        onMouseLeave={() => setHoveredIdx(null)}
      >
        {yTicks.map((tick, idx) => (
          <g key={idx}>
            <line
              x1={padLeft}
              x2={width - padRight}
              y1={tick.y}
              y2={tick.y}
              stroke="#e5e7eb"
              strokeDasharray="3 3"
            />
            <text
              x={width - padRight + 6}
              y={tick.y + 4}
              fontSize="11"
              fill="#6b7280"
            >
              {tick.price.toFixed(1)}
            </text>
          </g>
        ))}

        {candles.map((c, idx) => {
          const cx = padLeft + idx * slotW + slotW / 2;
          const isUp = c.close >= c.open;
          const color = isUp ? '#10b981' : '#ef4444';
          const yHigh = yForPrice(c.high);
          const yLow = yForPrice(c.low);
          const yOpen = yForPrice(c.open);
          const yClose = yForPrice(c.close);
          const bodyTop = Math.min(yOpen, yClose);
          const bodyH = Math.max(1.5, Math.abs(yClose - yOpen));
          const isHovered = hoveredIdx === idx;

          return (
            <g
              key={c.candle_time}
              onMouseEnter={() => setHoveredIdx(idx)}
              style={{ cursor: 'crosshair' }}
            >
              {isHovered && (
                <rect
                  x={padLeft + idx * slotW}
                  y={padTop}
                  width={slotW}
                  height={plotH}
                  fill="rgba(37, 99, 235, 0.08)"
                />
              )}
              <line
                x1={cx}
                x2={cx}
                y1={yHigh}
                y2={yLow}
                stroke={color}
                strokeWidth={1.3}
              />
              <rect
                x={cx - bodyW / 2}
                y={bodyTop}
                width={bodyW}
                height={bodyH}
                fill={color}
                rx={0.5}
              />
              {idx % xLabelStep === 0 && (
                <text
                  x={cx}
                  y={height - 8}
                  textAnchor="middle"
                  fontSize="10.5"
                  fill="#6b7280"
                >
                  {formatTimeShort(c.candle_time)}
                </text>
              )}
            </g>
          );
        })}
      </svg>
    </div>
  );
}

export function BtcPanel() {
  const [useCache, setUseCache] = useState(false);
  const [latest, setLatest] = useState<BtcLatestResponse | null>(null);
  const [candlesData, setCandlesData] = useState<BtcCandlesResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const loadAll = useCallback(async (cacheFlag: boolean) => {
    setLoading(true);
    try {
      const [latestRes, candlesRes] = await Promise.all([
        fetchBtcLatest(cacheFlag),
        fetchBtcCandles(cacheFlag, 60),
      ]);
      setLatest(latestRes);
      setCandlesData(candlesRes);
      setError(null);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      setError(`無法取得 BTC 價格資料：${msg}`);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadAll(useCache);
    return subscribeServerEvents((event) => {
      if (event.type === 'btc') {
        void loadAll(useCache);
      }
    });
  }, [useCache, loadAll]);

  const isUp =
    latest?.price != null && latest?.open != null
      ? latest.price >= latest.open
      : true;

  return (
    <section className="card">
      <div className="card-title-row">
        <div>
          <h2>BTC / USD 即時價格與 1 分鐘 K 線（每 60 秒自動抓取存 SQL）</h2>
          <p className="hint-text hn-subhint">
            JMeter 壓測端點：
            <code>/api/btc/latest?use_cache={useCache ? 'true' : 'false'}</code>
            {' · '}K 線端點：
            <code>/api/btc/candles?use_cache={useCache ? 'true' : 'false'}</code>
          </p>
        </div>
        <div className="task-actions">
          <button
            type="button"
            className={useCache ? 'btn btn-ghost btn-sm' : 'btn btn-primary btn-sm'}
            onClick={() => setUseCache(false)}
          >
            直擊 PostgreSQL
          </button>
          <button
            type="button"
            className={useCache ? 'btn btn-primary btn-sm' : 'btn btn-ghost btn-sm'}
            onClick={() => setUseCache(true)}
          >
            經過 Redis 快取
          </button>
          <button
            type="button"
            className="btn btn-ghost btn-sm"
            onClick={() => void loadAll(useCache)}
          >
            重新整理
          </button>
        </div>
      </div>

      {error && <div className="alert alert-error">{error}</div>}

      <div className="btc-grid">
        <div className="btc-chart-card">
          <div className="btc-block-title">
            <span>K 線圖（1m Candlestick · 最近 {candlesData?.count ?? 0} 根）</span>
            {candlesData?.exchange && (
              <span className="mini-badge status-completed">
                {candlesData.exchange.toUpperCase()}
              </span>
            )}
          </div>
          {loading && !candlesData ? (
            <div className="empty-state">載入 K 線圖中…</div>
          ) : (
            <CandlestickChart candles={candlesData?.candles ?? []} />
          )}
        </div>

        <div className="btc-latest-card">
          <div className="btc-block-title">
            <span>最新報價（API 回傳）</span>
            {latest && (
              <span className="mini-badge status-running">{latest.source}</span>
            )}
          </div>

          <div
            className={`btc-price-value ${isUp ? 'btc-up' : 'btc-down'}`}
            id="btc-latest-price"
          >
            {formatUsd(latest?.price)}
          </div>

          <dl className="btc-meta-list">
            <div>
              <dt>最新獲取時間</dt>
              <dd id="btc-fetched-at">{formatDateTime(latest?.fetched_at)}</dd>
            </div>
            <div>
              <dt>K 棒時間</dt>
              <dd>{formatDateTime(latest?.candle_time)}</dd>
            </div>
            <div>
              <dt>交易所來源</dt>
              <dd>{latest?.exchange ? latest.exchange.toUpperCase() : '--'}</dd>
            </div>
            <div>
              <dt>本根高 / 低</dt>
              <dd>
                {formatUsd(latest?.high)} / {formatUsd(latest?.low)}
              </dd>
            </div>
          </dl>
        </div>
      </div>
    </section>
  );
}
