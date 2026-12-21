import random
import threading
import time

import requests

from src.logger import get_ingestion_logger
from src.common.validators import (
    ExtractValidationError,
    validate_json_object,
)


class TMDBAuthError(Exception):
    pass


class TMDBApiError(Exception):
    pass


class RateLimiter:
    def __init__(self, requests_per_second=15.0):
        self.min_interval = 1.0 / float(requests_per_second)
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def acquire(self):
        with self._lock:
            now = time.monotonic()
            wait_time = self._next_allowed - now
            if wait_time > 0:
                self._next_allowed += self.min_interval
            else:
                self._next_allowed = now + self.min_interval
                wait_time = 0.0
        if wait_time > 0:
            time.sleep(wait_time)

    def backoff(self, wait_seconds=5.0):
        delay = float(wait_seconds)
        if delay <= 0:
            return
        with self._lock:
            target = time.monotonic() + delay
            if target > self._next_allowed:
                self._next_allowed = target


def compute_backoff_delay(attempt, base_delay, max_delay, jitter=True):
    delay = min(float(max_delay), float(base_delay) * (2 ** attempt))
    if jitter:
        return random.uniform(delay * 0.5, delay)
    return delay


def parse_retry_after(header_value):
    if header_value is None:
        return None
    try:
        seconds = float(str(header_value).strip())
        return seconds if seconds > 0 else None
    except ValueError:
        return None


class TMDBApiClient:
    def __init__(self, base_url, access_token, api_config, logger=None):
        if not access_token:
            raise ValueError("Chưa cấu hình ACCESS_TOKEN / TMDB_ACCESS_TOKEN trong file .env")

        self.base_url = str(base_url).rstrip("/")
        self.access_token = access_token
        self.timeout_seconds = float(api_config.get("timeout_seconds", 15))

        retry_cfg = api_config.get("retry") or {}
        self.max_retries = int(retry_cfg.get("max_retries", 5))
        self.base_delay = float(retry_cfg.get("base_delay_seconds", 1.0))
        self.max_delay = float(retry_cfg.get("max_delay_seconds", 30.0))
        self.jitter = bool(retry_cfg.get("jitter", True))
        self.retry_statuses = set(retry_cfg.get("retry_statuses") or [429, 500, 502, 503, 504])
        self.no_retry_statuses = set(retry_cfg.get("no_retry_statuses") or [401, 403])
        self.soft_delete_status = int(retry_cfg.get("soft_delete_status", 404))

        self.rate_limiter = RateLimiter(api_config.get("requests_per_second", 15))
        self.logger = logger or get_ingestion_logger("extract")
        self._local = threading.local()
        self._sessions = []
        self._sessions_lock = threading.Lock()

    def get_session(self):
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update(
                {
                    "accept": "application/json",
                    "Authorization": f"Bearer {self.access_token}",
                }
            )
            self._local.session = session
            with self._sessions_lock:
                self._sessions.append(session)
        return session

    def close(self):
        with self._sessions_lock:
            for session in self._sessions:
                try:
                    session.close()
                except Exception:
                    pass
            self._sessions.clear()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def compute_429_delay(self, attempt, retry_after_header):
        retry_after = parse_retry_after(retry_after_header)
        if retry_after is not None:
            return retry_after + (random.uniform(0.0, 0.25) if self.jitter else 0.0)
        return compute_backoff_delay(attempt, self.base_delay, self.max_delay, self.jitter)

    def handle_retryable_status(self, endpoint, status, attempt, headers):
        if attempt >= self.max_retries:
            raise TMDBApiError(
                f"TMDB trả về HTTP {status} sau {attempt} lần retry tại {endpoint}"
            )
        if status == 429:
            sleep_sec = self.compute_429_delay(attempt, headers.get("Retry-After"))
            self.rate_limiter.backoff(sleep_sec)
            self.logger.warning(
                "HTTP 429 tại %s (lần %d/%d), tạm dừng toàn bộ thread %.2fs",
                endpoint,
                attempt + 1,
                self.max_retries,
                sleep_sec,
            )
            return
        sleep_sec = compute_backoff_delay(attempt, self.base_delay, self.max_delay, self.jitter)
        self.logger.warning(
            "HTTP %d tại %s (lần %d/%d), thử lại sau %.2fs",
            status,
            endpoint,
            attempt + 1,
            self.max_retries,
            sleep_sec,
        )
        time.sleep(sleep_sec)

    def parse_json_response(self, res, endpoint):
        try:
            data = res.json()
        except ValueError as exc:
            raise ExtractValidationError(f"JSON không hợp lệ tại {endpoint}: {exc}") from exc
        validate_json_object(data, endpoint)
        return {"not_found": False, "status_code": res.status_code, "data": data}

    def get_json(self, endpoint, params=None, allow_404_soft_delete=False):
        url = f"{self.base_url}{endpoint}"
        session = self.get_session()

        for attempt in range(self.max_retries + 1):
            self.rate_limiter.acquire()
            try:
                res = session.get(url, params=params, timeout=self.timeout_seconds)
            except (requests.ConnectionError, requests.Timeout) as exc:
                if attempt >= self.max_retries:
                    raise TMDBApiError(f"Lỗi mạng sau {attempt} lần retry tại {endpoint}: {exc}") from exc
                sleep_sec = compute_backoff_delay(attempt, self.base_delay, self.max_delay, self.jitter)
                self.logger.warning(
                    "Lỗi kết nối/timeout tại %s (lần %d/%d), thử lại sau %.2fs: %s",
                    endpoint,
                    attempt + 1,
                    self.max_retries,
                    sleep_sec,
                    exc,
                )
                time.sleep(sleep_sec)
                continue

            status = res.status_code

            if status in self.no_retry_statuses:
                raise TMDBAuthError(f"Lỗi xác thực TMDB HTTP {status} tại {endpoint}")

            if status == self.soft_delete_status:
                if allow_404_soft_delete:
                    self.logger.warning("HTTP 404 tại %s -> đánh dấu soft-delete", endpoint)
                    return {"not_found": True, "status_code": status, "data": None}
                raise TMDBApiError(f"Không tìm thấy endpoint (HTTP 404): {endpoint}")

            if status in self.retry_statuses:
                self.handle_retryable_status(endpoint, status, attempt, res.headers)
                continue

            if status != 200:
                raise TMDBApiError(f"TMDB trả về HTTP {status} không hỗ trợ retry tại {endpoint}")

            return self.parse_json_response(res, endpoint)

        raise TMDBApiError(f"Không thể gọi {endpoint} sau {self.max_retries} lần retry")
