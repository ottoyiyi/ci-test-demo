from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest

import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import Settings, get_settings
from app.database import get_db_session
from app.models import Base, BtcCandle, HnStory, Task, TaskStatus
from app.web.main import create_app
from app.web.routes import get_arq_pool


class FakeArqPool:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.enqueued: list[tuple[str, str, str | None]] = []
        self.published: list[tuple[str, str]] = []

    async def ping(self) -> bool:
        return True

    async def enqueue_job(self, func_name: str, task_id: str, _job_id: str | None = None):
        self.enqueued.append((func_name, task_id, _job_id))
        return _job_id

    async def set(
        self,
        key: str,
        value: str,
        ex: int | None = None,
        nx: bool = False,
    ) -> bool:
        if nx and key in self.kv:
            return False
        self.kv[key] = value
        return True

    async def get(self, key: str) -> str | None:
        return self.kv.get(key)

    async def exists(self, key: str) -> int:
        return 1 if key in self.kv else 0

    async def delete(self, key: str) -> int:
        return 1 if self.kv.pop(key, None) is not None else 0

    async def scan_iter(self, match: str = "*"):
        prefix = match.rstrip("*")
        for k in list(self.kv.keys()):
            if k.startswith(prefix):
                yield k

    async def mget(self, keys: list[str]) -> list[str | None]:
        return [self.kv.get(k) for k in keys]

    async def publish(self, channel: str, message: str) -> int:
        self.published.append((channel, message))
        return 1


class TestWebApiAndDualStateCancel(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.output_dir = self.temp_dir.name

        self.engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

        self.session_factory = async_sessionmaker(
            bind=self.engine,
            class_=AsyncSession,
            expire_on_commit=False,
        )
        self.fake_redis = FakeArqPool()
        self.test_settings = Settings(
            DATABASE_URL="sqlite+aiosqlite:///:memory:",
            REDIS_URL="redis://localhost:6379/0",
            OUTPUT_DIR=self.output_dir,
            MAX_URLS_PER_TASK=10,
            SSRF_DNS_CHECK=False,
        )

        self.app = create_app(enable_lifespan=False)

        async def _override_db():
            async with self.session_factory() as session:
                yield session

        self.app.dependency_overrides[get_db_session] = _override_db
        self.app.dependency_overrides[get_arq_pool] = lambda: self.fake_redis
        self.app.dependency_overrides[get_settings] = lambda: self.test_settings

        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.app),
            base_url="http://testserver",
        )

    async def asyncTearDown(self) -> None:
        await self.client.aclose()
        await self.engine.dispose()
        self.temp_dir.cleanup()

    async def test_create_and_cancel_pending_task(self) -> None:
        res = await self.client.post(
            "/api/tasks",
            json={"urls": ["https://example.com", "https://example.org"]},
        )
        self.assertEqual(res.status_code, 201)
        body = res.json()
        task_id = body["id"]
        self.assertEqual(body["status"], "PENDING")
        self.assertEqual(body["total_urls"], 2)
        self.assertEqual(len(self.fake_redis.enqueued), 1)

        cancel_res = await self.client.post(f"/api/tasks/{task_id}/cancel")
        self.assertEqual(cancel_res.status_code, 200)
        cancelled = cancel_res.json()
        self.assertEqual(cancelled["status"], "CANCELLED")
        self.assertIn(f"task:cancel:{task_id}", self.fake_redis.kv)

    async def test_cancel_running_task_transitions_to_cancelling_and_publishes(self) -> None:
        res = await self.client.post(
            "/api/tasks",
            json={"urls": ["https://example.com/1", "https://example.com/2"]},
        )
        task_id = res.json()["id"]

        async with self.session_factory() as session:
            task = await session.get(Task, task_id)
            assert task is not None
            task.status = TaskStatus.RUNNING.value
            await session.commit()

        cancel_res = await self.client.post(f"/api/tasks/{task_id}/cancel")
        self.assertEqual(cancel_res.status_code, 200)
        self.assertEqual(cancel_res.json()["status"], "CANCELLING")
        self.assertIn(f"task:cancel:{task_id}", self.fake_redis.kv)
        self.assertIn(("task:cancel_channel", task_id), self.fake_redis.published)

    async def test_rejects_ssrf_url_on_submission(self) -> None:
        res = await self.client.post(
            "/api/tasks",
            json={"urls": ["http://127.0.0.1:8000/api/health"]},
        )
        self.assertEqual(res.status_code, 400)

    async def test_streaming_download_for_completed_task(self) -> None:
        res = await self.client.post(
            "/api/tasks",
            json={"urls": ["https://example.com"]},
        )
        task_id = res.json()["id"]

        out_file = Path(self.output_dir) / f"task_{task_id}.txt"
        out_file.write_text("乾淨純文字測試內容\n第二行內容", encoding="utf-8")

        async with self.session_factory() as session:
            task = await session.get(Task, task_id)
            assert task is not None
            task.status = TaskStatus.COMPLETED.value
            task.completed_urls = 1
            task.file_path = str(out_file)
            await session.commit()

        dl_res = await self.client.get(f"/api/tasks/{task_id}/download")
        self.assertEqual(dl_res.status_code, 200)
        self.assertIn("乾淨純文字測試內容", dl_res.text)

        conflict_res = await self.client.post(f"/api/tasks/{task_id}/cancel")
        self.assertEqual(conflict_res.status_code, 409)

    async def test_hacker_news_feed_sql_vs_redis_cache(self) -> None:
        async with self.session_factory() as session:
            session.add_all(
                [
                    HnStory(
                        rank=1,
                        story_id="101",
                        title="Async Python Benchmark",
                        url="https://example.com/hn1",
                        points=256,
                        comments_count=84,
                        author="alice",
                        batch_version=3,
                    ),
                    HnStory(
                        rank=2,
                        story_id="102",
                        title="PostgreSQL vs Redis Under Load",
                        url="https://example.com/hn2",
                        points=190,
                        comments_count=42,
                        author="bob",
                        batch_version=3,
                    ),
                ]
            )
            await session.commit()

        # 1. 直擊 SQL 模式 (?use_cache=false)
        sql_res = await self.client.get("/api/feed/hn?use_cache=false")
        self.assertEqual(sql_res.status_code, 200)
        sql_body = sql_res.json()
        self.assertEqual(sql_body["source"], "postgresql")
        self.assertEqual(sql_body["batch_version"], 3)
        self.assertEqual(sql_body["count"], 2)

        # 2. 啟用快取模式：首次 Cache Miss 從 SQL 回填 Redis，第二次直接命中 Redis 快取
        miss_res = await self.client.get("/api/feed/hn?use_cache=true")
        self.assertEqual(miss_res.status_code, 200)
        self.assertEqual(miss_res.json()["source"], "postgresql_cache_miss")

        hit_res = await self.client.get("/api/feed/hn?use_cache=true")
        self.assertEqual(hit_res.status_code, 200)
        hit_body = hit_res.json()
        self.assertEqual(hit_body["source"], "redis_cache")
        self.assertEqual(hit_body["batch_version"], 3)
        self.assertEqual(hit_body["items"][0]["title"], "Async Python Benchmark")

    async def test_btc_latest_and_candles_sql_vs_redis_cache(self) -> None:
        t1 = datetime(2026, 12, 7, 4, 48, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 12, 7, 4, 49, 0, tzinfo=timezone.utc)
        async with self.session_factory() as session:
            session.add_all(
                [
                    BtcCandle(
                        bucket_time=t1,
                        open=98000.0,
                        high=98200.0,
                        low=97900.0,
                        close=98150.5,
                        volume=12.5,
                        exchange="kraken",
                        fetched_at=t1,
                    ),
                    BtcCandle(
                        bucket_time=t2,
                        open=98150.5,
                        high=98500.0,
                        low=98100.0,
                        close=98420.75,
                        volume=18.2,
                        exchange="kraken",
                        fetched_at=t2,
                    ),
                ]
            )
            await session.commit()

        # 1. /api/btc/latest 直擊 SQL
        sql_latest = await self.client.get("/api/btc/latest?use_cache=false")
        self.assertEqual(sql_latest.status_code, 200)
        body = sql_latest.json()
        self.assertEqual(body["source"], "postgresql")
        self.assertEqual(body["price"], 98420.75)
        self.assertEqual(body["exchange"], "kraken")

        # 2. /api/btc/latest 啟用快取：首次 miss 回填，第二次 hit Redis
        miss_latest = await self.client.get("/api/btc/latest?use_cache=true")
        self.assertEqual(miss_latest.status_code, 200)
        self.assertEqual(miss_latest.json()["source"], "postgresql_cache_miss")

        hit_latest = await self.client.get("/api/btc/latest?use_cache=true")
        self.assertEqual(hit_latest.status_code, 200)
        self.assertEqual(hit_latest.json()["source"], "redis_cache")
        self.assertEqual(hit_latest.json()["price"], 98420.75)

        # 3. /api/btc/candles 回傳由舊到新的 K 線
        candles_res = await self.client.get("/api/btc/candles?use_cache=false&limit=10")
        self.assertEqual(candles_res.status_code, 200)
        candles_body = candles_res.json()
        self.assertEqual(candles_body["count"], 2)
        self.assertEqual(candles_body["candles"][0]["close"], 98150.5)
        self.assertEqual(candles_body["candles"][1]["close"], 98420.75)

    async def test_online_workers_endpoint(self) -> None:
        self.fake_redis.kv["worker:alive:worker-1"] = '{"worker_id":"worker-1","hostname":"w1","max_concurrent_pages":5}'
        self.fake_redis.kv["worker:alive:worker-2"] = '{"worker_id":"worker-2","hostname":"w2","max_concurrent_pages":5}'

        res = await self.client.get("/api/workers")
        self.assertEqual(res.status_code, 200)
        body = res.json()
        self.assertEqual(body["online_count"], 2)
        self.assertEqual([w["worker_id"] for w in body["workers"]], ["worker-1", "worker-2"])


if __name__ == "__main__":
    unittest.main()
