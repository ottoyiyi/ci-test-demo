# Async Playwright Plain-Text Crawler

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async_API-009688?logo=fastapi&logoColor=white)
![Playwright](https://img.shields.io/badge/Playwright-v1.50.0-2EAD33?logo=playwright&logoColor=white)
![Redis](https://img.shields.io/badge/Redis_7-ARQ_%26_Pub%2FSub-DC382D?logo=redis&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL_16-Metadata-4169E1?logo=postgresql&logoColor=white)
![React](https://img.shields.io/badge/React_19-TypeScript-61DAFB?logo=react&logoColor=black)
![Docker](https://img.shields.io/badge/Docker_Compose-4_Services-2496ED?logo=docker&logoColor=white)

一套專為**高穩定度、前後端完全非阻塞、防記憶體洩漏**所設計的 Docker 化非同步網頁純文字爬蟲系統。

系統將 Web API 與高耗能瀏覽器爬蟲徹底解耦為獨立容器，透過 **Redis (ARQ + Pub/Sub)** 支援**「佇列等待中 (`PENDING`)」與「執行中 (`RUNNING`)」雙態即時取消**，並以跨容器共用 Volume 進行串流讀寫，可隨時透過一行指令橫向擴充 Worker 算力。

---

## 介面預覽 (Dashboard Preview)

![系統任務管理面板實測畫面](docs/dashboard.png)

---

## 核心工程亮點 (Key Highlights)

- **四服務容器解耦與水平擴充**：拆分為 `web`（`python:3.11-slim` 無瀏覽器輕量映像檔）、`worker`（鎖定官方 `mcr.microsoft.com/playwright/python:v1.50.0-noble` + `2GB` 共享記憶體）、`redis` 與 `db` 四個獨立服務，支援 `docker compose up -d --scale worker=N` 無狀態橫向擴充。
- **雙態即時取消機制 (Dual-State Cancellation)**：
  - **`PENDING` 佇列中取消**：以 Redis Cancel Flag 搭配原子化 SQL 條件更新與 ARQ `job.abort()` 撤銷任務；Worker 取件入口具備防線，確保已取消任務**零開啟分頁**直接跳過。
  - **`RUNNING` 執行中主動中斷**：透過 Redis Pub/Sub `task:cancel_channel` 毫秒級廣播，由目標 Worker 對執行中的 `asyncio.Task` 與所有子網址協程觸發 `.cancel()`，並在 `finally` 強制關閉 `Page` / `BrowserContext` 與清除暫存 `.tmp.txt` 檔。
- **長期穩定與防記憶體洩漏設計**：
  - 摒棄傳統多進程開瀏覽器做法，單一 Worker 維持 **1 顆共享 Chromium**，搭配 `asyncio.Semaphore` 限制併發分頁數與獨立 `BrowserContext` 隔離 Cookie / 快取。
  - **網路層精準攔截**：於請求階段直接 `abort()` 圖片（`image`）、影音（`media`）與字型（`font`），但**刻意保留 `stylesheet` (CSS)**，確保 `page.inner_text("body")` 能正確依排版樣式過濾 `display: none` 隱藏選單與雜訊。
  - **定期回收與清理**：每累計完成指定任務數（預設 `30` 筆）自動於空檔重啟乾淨的 Chromium 消除底層記憶體碎片；背景排程自動清理超過 24 小時的輸出檔與無心跳租約之孤兒任務。
- **零複製跨容器串流 I/O**：PostgreSQL 僅儲存輕量任務帳本（Metadata），爬取文字由 Worker 透過 `aiofiles` 以 Append 模式串流寫入共用 Docker Volume，再由 Web 透過 FastAPI `FileResponse` 分塊串流下載，徹底避免大型文本塞爆資料庫或記憶體。
- **雙層抗 SSRF 安全防護**：於 API 提交階段與 Playwright 導向攔截階段雙重阻擋非 `http/https` 協議、本機與私有網段（`127.0.0.0/8`、`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`、`169.254.0.0/16`、IPv6 Loopback、變形整數 IP）及 `302 Redirect` 轉址攻擊。
- **自動化單元測試與 Bombadil UI 驗證**：GitHub Actions CI 整合無外部依賴之記憶體內 ASGI / SQLite 單元測試，以及 **Antithesis Bombadil** 無頭瀏覽器隨機互動模糊測試（UI Fuzzing）。

---

## 系統架構與雙態取消流程 (Architecture)

### 1. Docker Compose 四服務與資料流架構

```mermaid
flowchart LR
    UI["React Dashboard (Conditional Polling)"]
    subgraph Compose["Docker Compose Network"]
        Web["web (FastAPI + Static UI / python:3.11-slim)"]
        Redis["redis (ARQ Queue + Cancel Flag + Pub/Sub)"]
        DB["db (PostgreSQL 16: Task Metadata Only)"]
        Worker["worker (Playwright Async + Chromium / shm: 2gb)"]
        Vol[("Shared Volume: /app/outputs (*.txt)")]
    end

    UI -- "REST API / File Download" --> Web
    Web -- "Async SQLAlchemy (asyncpg)" --> DB
    Web -- "Enqueue / SET Flag / PUBLISH" --> Redis
    Web -- "Read-Only Stream (:ro)" --> Vol
    Redis -- "Dequeue + Pub/Sub Push" --> Worker
    Worker -- "Update Progress & Status" --> DB
    Worker -- "aiofiles Append / Cleanup" --> Vol
```

### 2. `PENDING` 與 `RUNNING` 雙態取消時序圖

```mermaid
sequenceDiagram
    participant User as React UI
    participant Web as Web API
    participant Redis as Redis (Flag + Pub/Sub)
    participant DB as PostgreSQL
    participant Worker as Playwright Worker

    User->>Web: POST /api/tasks/{id}/cancel
    Web->>Redis: SET task:cancel:{id} "1" EX 86400

    alt 任務仍在佇列等待 (PENDING)
        Web->>DB: UPDATE tasks SET status='CANCELLED' WHERE status='PENDING'
        Web->>Redis: ARQ job.abort()
        Web-->>User: 200 OK (CANCELLED)
        Note over Redis,Worker: Worker 入口檢查到 Flag 直接跳過，不開任何分頁
    else 任務正在爬取中 (RUNNING)
        Web->>DB: UPDATE tasks SET status='CANCELLING' WHERE status='RUNNING'
        Web->>Redis: PUBLISH task:cancel_channel "{id}"
        Web-->>User: 200 OK (CANCELLING)
        Redis-->>Worker: 長連線訂閱收到 "{id}"
        Worker->>Worker: 中斷主任務與所有子 URL 協程 (.cancel())
        Worker->>Worker: finally 強制關閉所有 Page 與 BrowserContext
        Worker->>Worker: 刪除未完成的 task_{id}.tmp.txt
        Worker->>DB: UPDATE tasks SET status='CANCELLED', file_path=NULL
    end
```

---

## 專案目錄結構 (Project Structure)

```text
.
├── .env.example                 # 環境變數範本（供 Docker Compose 讀取）
├── Dockerfile.web               # Web 多階段建置檔 (Node 20 前端編譯 -> python:3.11-slim)
├── Dockerfile.worker            # Playwright Worker 映像檔 (鎖定 v1.50.0-noble)
├── docker-compose.yml           # 四服務 (db, redis, web, worker) + 共用 Volume 定義
├── requirements/
│   ├── base.txt                 # SQLAlchemy Async, asyncpg, ARQ, Redis, aiofiles
│   ├── web.txt                  # FastAPI, Uvicorn, 測試依賴
│   └── worker.txt               # Playwright==1.50.0
├── app/
│   ├── config.py                # Pydantic Settings 環境參數管理
│   ├── database.py              # 非同步資料庫連線池與自動建表
│   ├── models.py                # PostgreSQL tasks 資料表 ORM 模型
│   ├── schemas.py               # API 請求/回應資料結構
│   ├── security.py              # URL 格式驗證與雙層抗 SSRF 防護
│   ├── redis_ops.py             # Redis 取消標記、Pub/Sub 與租約心跳封裝
│   ├── web/
│   │   ├── main.py              # FastAPI 應用程式入口與前端靜態資源掛載
│   │   └── routes.py            # 任務 API、雙態取消與 FileResponse 分塊串流下載
│   └── worker/
│       ├── main.py              # ARQ WorkerSettings 啟動與優雅關閉生命週期
│       ├── browser.py           # 單一共享 Chromium + Semaphore + 定期回收重啟
│       ├── crawler.py           # 獨立 Context、網路攔截、可見文字抽取與串流寫檔
│       ├── cancel_sub.py        # Redis Pub/Sub 即時取消訂閱監聽器
│       └── cleanup.py           # 24 小時過期檔案清理與孤兒任務回收排程
├── frontend/                    # React 19 + TypeScript 動態多網址表單與條件式輪詢看板
├── tests/                       # 抗 SSRF 與雙態取消 API 記憶體內單元測試
└── .github/workflows/ci.yml     # Docker Compose + 單元測試 + Bombadil UI 自動化驗證
```

---

## 快速啟動與擴充指南 (Quick Start)

### 1. 啟動完整四服務系統
```bash
# 1. 複製環境變數設定檔
cp .env.example .env

# 2. 建置映像檔並於背景啟動四個容器
docker compose up -d --build

# 3. 檢查容器健康狀態
docker compose ps
```
啟動完成後，開啟瀏覽器造訪：**http://localhost:8000**

### 2. 橫向擴充 Worker 消化大量佇列任務
當佇列中有大量待爬任務時，無須重啟 Web 或資料庫，直接動態擴充 Worker 容器數量即可平行消化：
```bash
# 擴充至 3 台獨立 Playwright Worker 容器共同消費 Redis 佇列
docker compose up -d --scale worker=3

# 尖峰過後縮回 1 台
docker compose up -d --scale worker=1
```

---

## REST API 端點一覽

| 方法 | 路徑 | 說明 |
| :--- | :--- | :--- |
| `POST` | `/api/tasks` | 驗證網址與抗 SSRF 後建立 `PENDING` 任務並推入 ARQ 佇列，立即回傳任務資訊 |
| `GET` | `/api/tasks` | 查詢任務清單、即時進度計數、錯誤摘要與是否存在進行中任務 (`has_active`) |
| `GET` | `/api/tasks/{task_id}` | 查詢單一任務狀態與各網址個別執行明細 |
| `POST` | `/api/tasks/{task_id}/cancel` | 觸發雙態取消（`PENDING` 原子取消 / `RUNNING` 發送 Pub/Sub 主動中斷） |
| `GET` | `/api/tasks/{task_id}/download` | 以 `FileResponse` 串流分塊下載已完成或部分成功任務之 UTF-8 `.txt` 輸出檔 |
| `GET` | `/api/feed/hn` | 讀取每分鐘自動刷新的 Hacker News 熱門榜（支援 `?use_cache=false/true` 對照壓測 PostgreSQL 與 Redis 快取） |
| `GET` | `/api/health` | 檢查 PostgreSQL 與 Redis 連線健康狀態 |

---

## 環境變數配置說明 (`.env`)

| 變數名稱 | 預設值 | 說明 |
| :--- | :--- | :--- |
| `WEB_PORT` | `8000` | Web 介面與 API 對外連接埠 |
| `DB_POOL_SIZE` | `20` | PostgreSQL 非同步連線池常駐連線數 |
| `MAX_URLS_PER_TASK` | `50` | 單次提交任務允許的最大網址數量 |
| `MAX_CONCURRENT_PAGES` | `5` | 單一 Worker 共享 Chromium 同時開啟的最大分頁上限 |
| `WORKER_CONCURRENT_TASKS` | `1` | 單一 Worker 容器同時從佇列領取的任務數 |
| `PAGE_TIMEOUT_MS` | `15000` | 單一網頁載入逾時上限（毫秒） |
| `BROWSER_RECYCLE_AFTER_TASKS` | `30` | 累計完成幾筆任務後於空檔自動回收重啟 Chromium |
| `FILE_RETENTION_HOURS` | `24` | 共用 Volume 上 `.txt` 輸出檔保留時數（逾時自動刪除） |
| `HN_REFRESH_INTERVAL_SECONDS` | `60` | Worker 背景自動刷新 Hacker News 榜單寫入 SQL 與 Redis 的週期秒數 |

---

## 自動化測試與驗收驗證 (Testing & Verification)

### 執行單元測試（API + 抗 SSRF 防護）
採用 `IsolatedAsyncioTestCase` 搭配記憶體內 `sqlite+aiosqlite:///:memory:` 與 `httpx.ASGITransport`，零外部網路依賴即可毫秒級驗證核心邏輯：
```bash
docker compose exec web python -m unittest discover -s tests -v
```

### 四項核心驗收場景
1. **並發與部分失敗容錯 (`PARTIAL_SUCCESS`)**：同時提交含正常網址與無效網域的批次任務並連續送出第 2 筆任務，驗證前端操作不阻塞、Redis 排隊正常，且單頁報錯不中斷整批任務並仍可下載成功部分的 `.txt`。
2. **佇列中取消 (`PENDING -> CANCELLED`)**：連續送出多筆任務並取消尚在排隊的任務，驗證狀態立即轉為 `CANCELLED` 且 Worker 完全不開啟瀏覽器分頁。
3. **執行中即時取消 (`RUNNING -> CANCELLING -> CANCELLED`)**：於多網址爬取中途點擊取消，驗證按鈕即時鎖定防連點、Worker 毫秒級中斷所有子協程、關閉 `Page` / `BrowserContext` 並清除殘留暫存檔。
4. **輸出純淨度與記憶體穩定度**：驗證下載之 `.txt` 排除 `<script>`、`<style>` 與隱藏選單雜訊，並可透過 `docker stats` 觀察多次任務與瀏覽器回收後的平穩記憶體表現。
