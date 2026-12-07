# 容器化瀏覽器任務排程與即時數據平台

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Lightweight_API-009688?logo=fastapi&logoColor=white)
![Playwright](https://img.shields.io/badge/Playwright-v1.50.0-2EAD33?logo=playwright&logoColor=white)
![Redis](https://img.shields.io/badge/Redis_7-Queue_%7C_Cache_%7C_Pub%2FSub-DC382D?logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL_16-Storage-4169E1?logo=postgresql&logoColor=white)
![React](https://img.shields.io/badge/React_19-TypeScript_%2B_SSE-61DAFB?logo=react&logoColor=black)
![JMeter](https://img.shields.io/badge/JMeter-5.6.3_Benchmark-D22128?logo=apachejmeter&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-Scalable_Workers-2496ED?logo=docker&logoColor=white)

一套以**「前後端徹底解耦、Worker 任務可自訂與水平擴充、前端即時響應、高併發快取驗證」**為核心的 Docker 化任務排程與即時數據看板架構。

專案中的**瀏覽器批次擷取、每分鐘 BTC/USD K 線抓取與 Hacker News 熱門榜**皆作為**可替換的示範任務模組（Pluggable Workloads）**運行在獨立 Worker 上；底層架構可直接延伸至各類瀏覽器自動化操作、多帳號任務排程、影像/OCR 處理或即時行情看板，無須重寫派發、取消、推播與擴充機制。

---

## 介面預覽 (Dashboard Preview)

![系統即時看板與任務管理面板](docs/dashboard.png)

---

## 核心架構亮點 (Architecture Highlights)

### 1. 前後端解耦與前端即時響應（FastAPI + React + SSE）
- **輕量 Web API 層**：`web` 容器使用無瀏覽器的 `python:3.11-slim`，只負責驗證請求、派發任務、串流下載與提供查詢 API，**完全不執行耗時的瀏覽器或背景計算**，確保高併發下前端操作依然流暢不卡頓。
- **跨容器即時推播（Redis Pub/Sub → SSE）**：當 Worker 或 API 更新 PostgreSQL / Redis 時，透過 Redis `events:updates` 頻道廣播，由 Web 的單一背景訂閱者扇出（Fan-out）至 `GET /api/events`（Server-Sent Events）。前端全分頁僅共用一條 `EventSource` 連線，資料寫入瞬間自動刷新 K 線圖、最新價格與任務進度（斷線時自動退回輪詢備援）。

### 2. 可自訂的背景執行層與水平擴充架構
- **任務佇列消費（ARQ + Redis Pull 模式）**：專責處理使用者派發的長耗時瀏覽器任務（目前示範為批次網頁擷取，可自由替換為自動化操作或資料處理）。各節點依 `WORKER_CONCURRENT_TASKS` 上限主動領取任務，滿載時其餘任務留在 Redis 排隊，避免過載。
- **獨立定時排程（不佔用佇列配額）**：每分鐘抓取公開交易所 BTC/USD 1 分鐘 K 線與 Hacker News 熱門榜，與佇列任務分開執行避免互相阻塞，並透過 Redis 分散式鎖（`SET ... NX EX`）確保多節點運行時不會重複抓取；亦預留環境變數開關（`BTC_FEED_ENABLED` / `HN_FEED_ENABLED`），日後可直接拆成獨立排程容器。
- **水平擴充（Scale-Out）與線上節點監控**：可隨時透過 `docker compose up -d --scale worker=N` 增減執行節點（無須重啟 Web 與資料庫），並由各節點定期寫入 Redis 心跳，在前端頂部即時顯示目前在線節點數。

### 3. 雙態即時取消與長時運行穩定控管
- **排隊中 (`PENDING`) 與執行中 (`RUNNING`) 皆可即時取消**：
  - `PENDING`：寫入 Redis 取消標記 + 原子條件更新 SQL + `job.abort()`，Worker 取件前直接攔截跳過（零開啟瀏覽器分頁）。
  - `RUNNING`：透過 Redis Pub/Sub `task:cancel_channel` 毫秒級廣播中斷訊號，目標 Worker 立即中止任務與所有子協程，並在 `finally` 強制關閉 `Page` / `BrowserContext`、刪除未完成暫存檔。
- **長期運行防資源洩漏**：
  - 單一 Worker 維護共享 Chromium 實例、以獨立 `BrowserContext` 隔離任務環境並控制同時分頁上限，每完成指定任務數（預設 `30` 筆）於空檔自動回收重啟。
  - 任務輸出檔透過共用 Volume（Worker 讀寫、Web 唯讀 `:ro`）串流寫入與分塊下載，避免大型文本佔用資料庫與記憶體；背景維護迴圈自動清理超過 24 小時之過期檔案，並依 Redis Lease 心跳租約回收異常重啟留下的孤兒任務。

### 4. Redis 冷熱資料分層與 JMeter 壓測實證
- **冷熱分層設計**：高頻查詢的熱資料（最新 BTC 報價、最近 60 根 K 線）快取於 Redis（含 TTL），歷史時間序列與任務帳本持久化於 PostgreSQL，保護資料庫連線池不被讀取流量打滿。
- **容器化 JMeter 對照壓測**：內建參數化 [jmeter/btc_benchmark.jmx](jmeter/btc_benchmark.jmx)、Docker 壓測環境與 GitHub Actions 自動化報表，可直接針對 `/api/btc/latest?use_cache=false`（直擊 PostgreSQL）與 `use_cache=true`（Redis 快取）進行同條件 A/B 壓測。

#### JMeter 實測對照數據（`/api/btc/latest`）

| 測試模式 | Samples | Average | Max（長尾） | Std. Dev.（抖動） | Error % | Throughput |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **PostgreSQL 直擊 (`use_cache=false`)** | 18,908 | 308 ms | 11,120 ms | 410.47 ms | 0.00% | 625.3 /sec |
| **Redis 快取 (`use_cache=true`)** | 36,200 | **160 ms** | **255 ms** | **26.89 ms** | 0.00% | **1,200.5 /sec** |

> 實測結果：導入 Redis 快取後吞吐量提升近 **2 倍**、平均延遲降低約 **48%**，並將高併發連線池排隊造成的 **11.1 秒**長尾延遲壓低至 **255 ms**。

### 5. 安全防護與自動化測試驗證
- **雙層抗 SSRF**：於 API 提交與瀏覽器請求攔截層雙重阻擋非 `http/https`、本機與私有網段（含 IPv6 Loopback 與轉址攻擊）。
- **自動化 CI 管線**：GitHub Actions 整合記憶體內單元測試（`SQLite :memory:` + `FakeArqPool`）、Bombadil UI 自動化驗證與 JMeter 壓力測試。

---

## 系統總體架構 (Architecture)

### 1. 容器服務與資料流架構

```mermaid
flowchart LR
    UI["React 19 Dashboard (REST + Single SSE)"]
    JM["JMeter Load Runner (Optional Profile)"]

    subgraph Compose["Docker Compose Network"]
        Web["web (FastAPI + Static UI + SSE Hub)"]
        Redis["redis (ARQ Queue + Cache + Lock + Pub/Sub)"]
        DB["db (PostgreSQL 16: Tasks & 1m BTC Candles)"]
        Worker["worker x N (Pluggable Browser & Feed Workers)"]
        Vol[("Shared Volume: /app/outputs")]
    end

    UI -- "REST API / File Stream" --> Web
    Web -. "GET /api/events (SSE Push)" .-> UI
    JM -- "GET /api/btc/latest?use_cache=true|false" --> Web
    Web -- "SQLAlchemy Pool (asyncpg)" --> DB
    Web -- "Enqueue / Cache / Pub-Sub" --> Redis
    Web -- "Read-Only (:ro)" --> Vol
    Redis -- "Dequeue / Cancel & Update Pub-Sub" --> Worker
    Worker -- "Upsert Candles / Update Task Status" --> DB
    Worker -- "Stream Write / Cleanup (rw)" --> Vol
```

### 2. `PENDING` 與 `RUNNING` 雙態即時取消流程

```mermaid
sequenceDiagram
    participant User as React UI
    participant Web as Web API
    participant Redis as Redis (Flag + Pub/Sub)
    participant DB as PostgreSQL
    participant Worker as Worker Pool

    User->>Web: POST /api/tasks/{id}/cancel
    Web->>Redis: SET task:cancel:{id} "1" EX 86400

    alt 任務尚在佇列等待 (PENDING)
        Web->>DB: UPDATE tasks SET status='CANCELLED' WHERE status='PENDING'
        Web->>Redis: ARQ job.abort() + PUBLISH events:updates
        Web-->>User: 200 OK (CANCELLED)
        Note over Redis,Worker: Worker 入口偵測到 Cancel Flag 直接跳過
    else 任務執行中 (RUNNING)
        Web->>DB: UPDATE tasks SET status='CANCELLING' WHERE status='RUNNING'
        Web->>Redis: PUBLISH task:cancel_channel "{id}"
        Web-->>User: 200 OK (CANCELLING)
        Redis-->>Worker: 訂閱監聽收到 "{id}"
        Worker->>Worker: 立即中斷任務與子協程 (.cancel())
        Worker->>Worker: finally 強制關閉 Page/Context 並刪除暫存檔
        Worker->>DB: UPDATE tasks SET status='CANCELLED', file_path=NULL
        Worker->>Redis: PUBLISH events:updates (通知前端 SSE 即時刷新)
    end
```

---

## 專案目錄結構 (Project Structure)

```text
.
├── .env.example                    # 環境變數範本
├── Dockerfile.web                  # Web 多階段建置 (Node 20 編譯 React -> python:3.11-slim)
├── Dockerfile.worker               # Worker 映像檔 (mcr.microsoft.com/playwright/python:v1.50.0-noble)
├── docker-compose.yml              # 核心四服務 (db, redis, web, worker) + 選配 jmeter profile
├── requirements/                   # 依職責拆分的 Python 依賴 (base / web / worker)
├── app/
│   ├── config.py                   # Pydantic Settings 環境參數管理
│   ├── database.py                 # PostgreSQL 連線池與自動建表
│   ├── models.py                   # ORM 資料表定義 (tasks, btc_candles, hn_stories)
│   ├── schemas.py                  # API 請求/回應 Schema 與序列化
│   ├── security.py                 # URL 驗證與雙層抗 SSRF 防護
│   ├── redis_ops.py                # Redis 取消標記、Pub/Sub、租約心跳、快取與分散式鎖
│   ├── web/
│   │   ├── main.py                 # FastAPI 入口、前端靜態檔與 SSE Broadcaster 生命週期
│   │   ├── events.py               # Redis Pub/Sub 單一訂閱者與 SSE 扇出廣播中心
│   │   └── routes.py               # 任務派發/取消/下載、BTC/HN API 與 /api/events SSE 端點
│   └── worker/
│       ├── main.py                 # Worker 啟動、註冊可自訂任務與背景排程迴圈
│       ├── browser.py              # 共享 Chromium 管理器、分頁上限與定期回收重啟
│       ├── crawler.py              # 示範任務模組 1：批次瀏覽器任務與串流寫檔
│       ├── btc_feed.py             # 示範排程模組 2：每分鐘公開交易所 BTC/USD 1m K 線抓取
│       ├── hn_feed.py              # 示範排程模組 3：每分鐘 Hacker News 榜單抓取
│       ├── cancel_sub.py           # Redis Pub/Sub 即時取消監聽器與執行中任務註冊表
│       └── cleanup.py              # 過期檔案自動清理與孤兒任務租約回收
├── frontend/                       # React 19 + TypeScript 看板（共用 SSE、K 線圖、任務管理）
├── jmeter/                         # Docker 化 JMeter 5.6.3 與參數化 SQL vs Redis 壓測腳本
├── tests/                          # 記憶體內 API、快取、雙態取消與 SSRF 單元測試
└── .github/workflows/
    ├── ci.yml                      # 單元測試與 Bombadil UI 自動化驗證
    └── jmeter.yml                  # GitHub Actions 一鍵執行 JMeter 壓測並產出報表
```

---

## 快速啟動、擴充與壓測 (Quick Start)

### 1. 啟動核心服務
```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```
啟動後開啟瀏覽器造訪：**http://localhost:8000**

### 2. 動態水平擴充 Worker
無需重啟 Web 或資料庫，即可依負載隨時調整 Worker 容器數：
```bash
# 擴充至 3 台獨立 Worker 共同消化 Redis 任務佇列
docker compose up -d --scale worker=3

# 負載降低後縮回 1 台
docker compose up -d --scale worker=1
```

### 3. 一鍵執行 Docker JMeter 壓測並產出 HTML 圖表報表
```bash
# 預設 100 threads / 15s ramp-up / 每組 30s，報表輸出至 .tmp/jmeter/report/index.html
docker compose --profile jmeter run --rm --build jmeter
```
亦可透過環境變數調整壓測強度（`JMETER_THREADS`、`JMETER_RAMPUP`、`JMETER_DURATION`），或於 GitHub Actions 的 **JMeter Load Test (SQL vs Redis)** 手動輸入參數雲端執行。

---

## 主要 API 端點

| 方法 | 路徑 | 說明 |
| :--- | :--- | :--- |
| `GET` | `/api/events` | **SSE 即時推播端點**，當 BTC、HN 或任務狀態更新時自動推送通知至前端 |
| `GET` | `/api/btc/latest` | 取得最新 BTC/USD 價格與獲取時間（支援 `?use_cache=false\|true` 供 JMeter 對照壓測） |
| `GET` | `/api/btc/candles` | 取得最近 1 分鐘 K 線 OHLCV 陣列（支援 `?limit=60&use_cache=false\|true`） |
| `POST` | `/api/tasks` | 派發背景任務至 Redis 佇列，立即回傳 `task_id`（不阻塞前端） |
| `GET` | `/api/tasks` | 查詢任務清單與即時進度 |
| `POST` | `/api/tasks/{task_id}/cancel` | 觸發雙態即時取消（`PENDING` / `RUNNING`） |
| `GET` | `/api/tasks/{task_id}/download` | 以分塊串流下載已完成任務之輸出檔 |
| `GET` | `/api/feed/hn` | 取得定時刷新的 Hacker News 榜單（支援 `?use_cache=false\|true`） |
| `GET` | `/api/workers` | 查詢目前在線 Worker 數量與心跳資訊（驗證 `--scale worker=N` 水平擴充） |
| `GET` | `/api/health` | 檢查 PostgreSQL 與 Redis 健康狀態 |

---

## 單元測試 (Unit Tests)

採用記憶體內 `sqlite+aiosqlite:///:memory:` 與 `FakeArqPool`，不依賴外部容器即可快速驗證 API、雙態取消、Redis 快取回填與抗 SSRF 防護：
```bash
docker compose exec web python -m unittest discover -s tests -v
```
