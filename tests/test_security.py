import unittest

from app.security import (
    URLValidationError,
    is_ip_forbidden,
    is_url_blocked_sync,
    validate_urls_batch,
)


class TestSSRFAndUrlSecurity(unittest.IsolatedAsyncioTestCase):
    async def test_allows_valid_public_urls(self) -> None:
        urls = [
            "https://example.com",
            "http://example.org/articles/123?lang=zh",
            "https://93.184.216.34/docs",
        ]
        validated = await validate_urls_batch(urls, max_urls=10, resolve_dns=False)
        self.assertEqual(len(validated), 3)
        self.assertEqual(validated[0], "https://example.com")

    async def test_blocks_non_http_schemes(self) -> None:
        bad_urls = [
            "file:///etc/passwd",
            "ftp://example.com/data.txt",
            "javascript:alert(1)",
            "gopher://127.0.0.1:6379/_INFO",
        ]
        for bad in bad_urls:
            with self.subTest(url=bad):
                with self.assertRaises(URLValidationError):
                    await validate_urls_batch([bad], max_urls=10, resolve_dns=False)

    async def test_blocks_loopback_private_link_local_and_internal_hosts(self) -> None:
        ssrf_targets = [
            "http://localhost:8000/api/health",
            "http://127.0.0.1:8000",
            "http://127.25.0.9/secret",
            "http://10.0.0.5/admin",
            "http://172.16.0.1/",
            "http://172.31.255.254/",
            "http://192.168.1.100/",
            "http://169.254.169.254/latest/meta-data/",
            "http://[::1]:8000/",
            "http://[::ffff:127.0.0.1]/",
            "http://2130706433/",
            "http://0x7f000001/",
            "http://redis:6379/",
            "http://db:5432/",
            "http://host.docker.internal:8000/",
        ]
        for target in ssrf_targets:
            with self.subTest(target=target):
                self.assertTrue(is_url_blocked_sync(target))
                with self.assertRaises(URLValidationError):
                    await validate_urls_batch([target], max_urls=10, resolve_dns=False)

    async def test_enforces_max_urls_limit(self) -> None:
        urls = [f"https://example.com/page/{i}" for i in range(6)]
        with self.assertRaises(URLValidationError):
            await validate_urls_batch(urls, max_urls=5, resolve_dns=False)

    def test_public_vs_private_ip_helper(self) -> None:
        self.assertTrue(is_ip_forbidden("127.0.0.1"))
        self.assertTrue(is_ip_forbidden("169.254.169.254"))
        self.assertTrue(is_ip_forbidden("::1"))
        self.assertFalse(is_ip_forbidden("8.8.8.8"))
        self.assertFalse(is_ip_forbidden("1.1.1.1"))


if __name__ == "__main__":
    unittest.main()
