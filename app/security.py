import asyncio
import ipaddress
import socket
from urllib.parse import urlsplit

FORBIDDEN_HOSTNAMES = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "ip6-localhost",
        "ip6-loopback",
        "host.docker.internal",
        "gateway.docker.internal",
        "metadata.google.internal",
        "db",
        "redis",
        "web",
        "worker",
    }
)

FORBIDDEN_SUFFIXES = (
    ".localhost",
    ".local",
    ".internal",
)

BLOCKED_NETWORKS = (
    ipaddress.ip_network("0.0.0.0/8"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("100.64.0.0/10"),
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("::/128"),
    ipaddress.ip_network("fc00::/7"),
    ipaddress.ip_network("fe80::/10"),
)


class URLValidationError(ValueError):
    """Raised when a URL fails format or SSRF validation."""


def _check_ip_obj_forbidden(
    ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address,
) -> bool:
    if isinstance(ip_obj, ipaddress.IPv6Address):
        if ip_obj.ipv4_mapped is not None:
            if _check_ip_obj_forbidden(ip_obj.ipv4_mapped):
                return True
        if ip_obj.sixtofour is not None:
            if _check_ip_obj_forbidden(ip_obj.sixtofour):
                return True
        if ip_obj.teredo is not None:
            server_ip, client_ip = ip_obj.teredo
            if _check_ip_obj_forbidden(server_ip) or _check_ip_obj_forbidden(client_ip):
                return True

    for net in BLOCKED_NETWORKS:
        if ip_obj.version == net.version and ip_obj in net:
            return True

    return bool(
        ip_obj.is_loopback
        or ip_obj.is_private
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    )


def is_ip_forbidden(ip_str: str) -> bool:
    cleaned = ip_str.strip().strip("[]")
    if "%" in cleaned:
        cleaned = cleaned.split("%", 1)[0]
    try:
        ip_obj = ipaddress.ip_address(cleaned)
    except ValueError:
        return False
    return _check_ip_obj_forbidden(ip_obj)


def _try_parse_nonstandard_ip(hostname: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Detect decimal/hex/octal IPv4 notations like 2130706433 or 0x7f000001 or 127.1."""
    cleaned = hostname.strip().strip("[]")
    if "%" in cleaned:
        cleaned = cleaned.split("%", 1)[0]
    try:
        return ipaddress.ip_address(cleaned)
    except ValueError:
        pass

    # Check inet_aton style IPv4 representations (octal, hex, shorthand dotted, integer)
    if all(ch in "0123456789abcdefABCDEFxX." for ch in cleaned):
        try:
            packed = socket.inet_aton(cleaned)
            return ipaddress.IPv4Address(packed)
        except OSError:
            pass
    return None


def validate_url_syntax_and_host(raw_url: str) -> tuple[str, str, int]:
    """Validate URL scheme, structure, and static hostname/IP rules without DNS I/O."""
    url = raw_url.strip()
    if not url:
        raise URLValidationError("網址不可為空白")
    if len(url) > 2048:
        raise URLValidationError("單一網址長度不可超過 2048 字元")

    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise URLValidationError(f"無效的網址格式: {url}") from exc

    scheme = (parsed.scheme or "").lower()
    if scheme not in {"http", "https"}:
        raise URLValidationError(f"僅允許 http:// 或 https:// 協議: {url}")

    if parsed.username is not None or parsed.password is not None:
        raise URLValidationError(f"禁止於網址內夾帶認證資訊: {url}")

    hostname = (parsed.hostname or "").strip().rstrip(".").lower()
    if not hostname:
        raise URLValidationError(f"網址缺少有效主機名稱: {url}")

    try:
        port = parsed.port or (443 if scheme == "https" else 80)
    except ValueError as exc:
        raise URLValidationError(f"無效的連接埠號: {url}") from exc

    if hostname in FORBIDDEN_HOSTNAMES or hostname.endswith(FORBIDDEN_SUFFIXES):
        raise URLValidationError(f"禁止存取本機或內部網路主機 ({hostname})")

    parsed_ip = _try_parse_nonstandard_ip(hostname)
    if parsed_ip is not None:
        if _check_ip_obj_forbidden(parsed_ip):
            raise URLValidationError(f"禁止存取私有或保留 IP 位址 ({hostname})")
        return url, hostname, port

    if "." not in hostname:
        raise URLValidationError(f"不允許單一標籤內部主機名稱 ({hostname})")

    return url, hostname, port


def is_url_blocked_sync(raw_url: str) -> bool:
    """Fast non-blocking check used inside Playwright request interception."""
    try:
        validate_url_syntax_and_host(raw_url)
        return False
    except URLValidationError:
        return True


async def check_dns_ssrf(hostname: str, port: int, fail_on_unresolvable: bool = False) -> None:
    """Resolve hostname asynchronously and reject if any resolved IP is internal/private."""
    parsed_ip = _try_parse_nonstandard_ip(hostname)
    if parsed_ip is not None:
        if _check_ip_obj_forbidden(parsed_ip):
            raise URLValidationError(f"禁止存取私有或保留 IP 位址 ({hostname})")
        return

    loop = asyncio.get_running_loop()
    try:
        infos = await asyncio.wait_for(
            loop.getaddrinfo(hostname, port, type=socket.SOCK_STREAM),
            timeout=3.0,
        )
    except (socket.gaierror, asyncio.TimeoutError, OSError) as exc:
        if fail_on_unresolvable:
            raise URLValidationError(f"無法解析網域名稱 ({hostname})") from exc
        # Allow syntactically valid public domain names that fail DNS at submission time
        # so batch tasks can record individual URL failures (PARTIAL_SUCCESS).
        return

    for family, _socktype, _proto, _canonname, sockaddr in infos:
        if family in (socket.AF_INET, socket.AF_INET6) and sockaddr:
            ip_str = sockaddr[0]
            if is_ip_forbidden(ip_str):
                raise URLValidationError(
                    f"網域 {hostname} 解析至禁止存取的內部/保留位址 ({ip_str})"
                )


async def validate_urls_batch(
    raw_urls: list[str],
    max_urls: int,
    resolve_dns: bool = True,
) -> list[str]:
    """Validate a batch of URLs for API submission."""
    cleaned_urls = [u.strip() for u in raw_urls if isinstance(u, str) and u.strip()]
    if not cleaned_urls:
        raise URLValidationError("請至少輸入一個有效網址")
    if len(cleaned_urls) > max_urls:
        raise URLValidationError(f"單次任務最多允許 {max_urls} 個網址（目前提交 {len(cleaned_urls)} 個）")

    parsed_entries: list[tuple[str, str, int]] = [
        validate_url_syntax_and_host(u) for u in cleaned_urls
    ]

    if resolve_dns:
        unique_hosts = {(host, port) for (_u, host, port) in parsed_entries}
        await asyncio.gather(
            *(check_dns_ssrf(host, port, fail_on_unresolvable=False) for host, port in unique_hosts)
        )

    return [u for (u, _h, _p) in parsed_entries]
