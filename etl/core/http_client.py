"""Client HTTP asynchrone robuste.

Encapsule aiohttp avec :
- Rate limiting par domaine (token bucket via aiolimiter)
- Semaphore de concurrence par domaine
- Retries exponentiels via tenacity (distinction erreurs permanentes / temporaires)
- Gestion propre du cycle de vie des sessions
"""

import asyncio
from dataclasses import dataclass
from typing import Any

import aiohttp
import structlog
from aiolimiter import AsyncLimiter
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

logger = structlog.get_logger()


class PermanentHTTPError(Exception):
    """Erreur HTTP non retentable (4xx hors 429)."""

    def __init__(self, status: int, url: str, body: str = ""):
        self.status = status
        self.url = url
        self.body = body
        super().__init__(f"HTTP {status} on {url}")


class TransientHTTPError(Exception):
    """Erreur HTTP retentable (5xx, 429, timeout)."""

    def __init__(self, status: int, url: str, body: str = ""):
        self.status = status
        self.url = url
        self.body = body
        super().__init__(f"HTTP {status} on {url}")


@dataclass
class DomainConfig:
    """Configuration de rate limiting et concurrence pour un domaine."""
    rate_per_second: float
    max_concurrent: int
    timeout: int


class HTTPClient:
    """Client HTTP async avec rate limiting et retries.

    Usage:
        async with HTTPClient(...) as client:
            data = await client.get_json("https://api.gbif.org/v1/species/212")
    """

    def __init__(self, domain_configs: dict[str, DomainConfig], user_agent: str):
        self._domain_configs = domain_configs
        self._user_agent = user_agent
        self._session: aiohttp.ClientSession | None = None
        self._limiters: dict[str, AsyncLimiter] = {}
        self._semaphores: dict[str, asyncio.Semaphore] = {}

        for domain, cfg in domain_configs.items():
            self._limiters[domain] = AsyncLimiter(cfg.rate_per_second, 1.0)
            self._semaphores[domain] = asyncio.Semaphore(cfg.max_concurrent)

    async def __aenter__(self) -> "HTTPClient":
        connector = aiohttp.TCPConnector(limit=100, enable_cleanup_closed=True)
        self._session = aiohttp.ClientSession(
            connector=connector,
            headers={"User-Agent": self._user_agent},
        )
        return self

    async def __aexit__(self, *exc: Any) -> None:
        if self._session:
            await self._session.close()
            # Laisser le temps aux connexions SSL de se fermer proprement
            await asyncio.sleep(0.25)

    def _resolve_domain(self, url: str) -> str:
        """Extrait le domaine de l'URL pour appliquer la bonne config."""
        for domain in self._domain_configs:
            if domain in url:
                return domain
        return "default"

    def _get_timeout(self, domain: str) -> aiohttp.ClientTimeout:
        cfg = self._domain_configs.get(domain)
        seconds = cfg.timeout if cfg else 30
        return aiohttp.ClientTimeout(total=seconds)

    async def _raw_request(
        self, method: str, url: str, **kwargs: Any
    ) -> tuple[int, str]:
        """Execute une requete brute et retourne (status, body).

        Leve PermanentHTTPError ou TransientHTTPError selon le code retour.
        """
        domain = self._resolve_domain(url)
        timeout = self._get_timeout(domain)

        async with self._session.request(method, url, timeout=timeout, **kwargs) as resp:
            body = await resp.text()
            status = resp.status

            if 200 <= status < 300:
                return status, body

            if status == 429 or status >= 500:
                raise TransientHTTPError(status, url, body)

            # 4xx (sauf 429) = erreur permanente
            raise PermanentHTTPError(status, url, body)

    @retry(
        retry=retry_if_exception_type(TransientHTTPError),
        wait=wait_exponential(multiplier=2, min=1, max=60),
        stop=stop_after_attempt(5),
        reraise=True,
    )
    async def _request_with_retry(
        self, method: str, url: str, **kwargs: Any
    ) -> tuple[int, str]:
        return await self._raw_request(method, url, **kwargs)

    async def get_json(self, url: str, params: dict | None = None) -> dict | list | None:
        """GET avec rate limiting, semaphore, et retries. Retourne le JSON parse."""
        domain = self._resolve_domain(url)
        limiter = self._limiters.get(domain)
        semaphore = self._semaphores.get(domain)

        if semaphore:
            await semaphore.acquire()
        try:
            if limiter:
                await limiter.acquire()
            _, body = await self._request_with_retry("GET", url, params=params)
            import json
            try:
                result = json.loads(body)
            except (json.JSONDecodeError, TypeError):
                return None
            return result if isinstance(result, (dict, list)) else None
        finally:
            if semaphore:
                semaphore.release()

    async def get_text(self, url: str, params: dict | None = None) -> str:
        """GET avec rate limiting, retourne le body texte brut."""
        domain = self._resolve_domain(url)
        limiter = self._limiters.get(domain)
        semaphore = self._semaphores.get(domain)

        if semaphore:
            await semaphore.acquire()
        try:
            if limiter:
                await limiter.acquire()
            _, body = await self._request_with_retry("GET", url, params=params)
            return body
        finally:
            if semaphore:
                semaphore.release()

    async def download_file(
        self, url: str, dest: Any, chunk_size: int = 1024 * 256
    ) -> int:
        """Telecharge un fichier volumineux en streaming. Retourne le nombre d'octets."""
        domain = self._resolve_domain(url)
        timeout = aiohttp.ClientTimeout(total=7200, sock_read=120)
        total = 0
        async with self._session.get(url, timeout=timeout) as resp:
            if resp.status >= 400:
                raise TransientHTTPError(resp.status, url)
            async for chunk in resp.content.iter_chunked(chunk_size):
                dest.write(chunk)
                total += len(chunk)
        return total
