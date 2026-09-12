"""
Facebook Concurrency Gate (AIMD)
Controls concurrent Facebook API batch calls using Additive Increase Multiplicative Decrease.
"""

import time
import threading
import logging
from typing import Optional

logger = logging.getLogger("FacebookConcurrencyGate")


class FacebookConcurrencyGate:
    """
    Concurrency Gate implementing AIMD:
    - MIN = 2, MAX = 8, INITIAL = 6
    - Success -> +1 every >= 20s (GROWTH_INTERVAL_MS)
    - Hard error (4/17/80000...) -> halve current concurrency, lock for 60s (COOLDOWN_AFTER_HIT_MS)
    - Idle > 30 minutes -> reset to INITIAL (6)
    - Synchronized across threads and optionally across Celery workers via Redis.
    """

    MIN_CONCURRENCY: int = 2
    MAX_CONCURRENCY: int = 8
    INITIAL_CONCURRENCY: int = 6
    GROWTH_INTERVAL_SEC: float = 20.0       # 20,000 ms
    COOLDOWN_AFTER_HIT_SEC: float = 60.0    # 60,000 ms
    IDLE_RESET_TIMEOUT_SEC: float = 1800.0  # 30 minutes (1,800,000 ms)

    REDIS_KEY_LIMIT = "fb:concurrency:limit"
    REDIS_KEY_LAST_GROWTH = "fb:concurrency:last_growth"
    REDIS_KEY_COOLDOWN = "fb:concurrency:cooldown_until"
    REDIS_KEY_LAST_ACTIVE = "fb:concurrency:last_active"

    def __init__(self, redis_client=None):
        self.redis = redis_client
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        
        now = time.time()
        # Local state (used directly or as cache for Redis)
        self._current_limit: int = self.INITIAL_CONCURRENCY
        self._in_flight: int = 0
        self._last_growth_ts: float = now
        self._cooldown_until_ts: float = 0.0
        self._last_active_ts: float = now

        # Initialize in Redis if not already set
        if self.redis:
            try:
                self.redis.set(self.REDIS_KEY_LIMIT, self.INITIAL_CONCURRENCY, nx=True)
                self.redis.set(self.REDIS_KEY_LAST_GROWTH, now, nx=True)
                self.redis.set(self.REDIS_KEY_COOLDOWN, 0.0, nx=True)
                self.redis.set(self.REDIS_KEY_LAST_ACTIVE, now, nx=True)
            except Exception as e:
                logger.warning(f"Failed to initialize ConcurrencyGate in Redis: {e}. Falling back to in-memory.")
                self.redis = None

    def _sync_from_redis(self):
        """Sync dynamic state from Redis if available."""
        if not self.redis:
            return
        try:
            val = self.redis.get(self.REDIS_KEY_LIMIT)
            if val is not None:
                self._current_limit = int(val)
            
            cd = self.redis.get(self.REDIS_KEY_COOLDOWN)
            if cd is not None:
                self._cooldown_until_ts = float(cd)

            lg = self.redis.get(self.REDIS_KEY_LAST_GROWTH)
            if lg is not None:
                self._last_growth_ts = float(lg)

            la = self.redis.get(self.REDIS_KEY_LAST_ACTIVE)
            if la is not None:
                self._last_active_ts = float(la)
        except Exception as e:
            logger.warning(f"Error reading concurrency state from Redis: {e}. Falling back to in-memory.")
            self.redis = None

    def _sync_to_redis(self):
        """Save dynamic state to Redis."""
        if not self.redis:
            return
        try:
            pipe = self.redis.pipeline()
            pipe.set(self.REDIS_KEY_LIMIT, self._current_limit, ex=86400)
            pipe.set(self.REDIS_KEY_COOLDOWN, self._cooldown_until_ts, ex=86400)
            pipe.set(self.REDIS_KEY_LAST_GROWTH, self._last_growth_ts, ex=86400)
            pipe.set(self.REDIS_KEY_LAST_ACTIVE, self._last_active_ts, ex=86400)
            pipe.execute()
        except Exception as e:
            logger.warning(f"Error saving concurrency state to Redis: {e}. Falling back to in-memory.")
            self.redis = None

    def check_idle_reset(self, now: Optional[float] = None) -> bool:
        """Resets concurrency to INITIAL if idle for > 30 minutes."""
        if now is None:
            now = time.time()
        
        if now - self._last_active_ts > self.IDLE_RESET_TIMEOUT_SEC:
            logger.info(f"Idle for > 30m ({now - self._last_active_ts:.0f}s). Resetting concurrency to {self.INITIAL_CONCURRENCY}")
            self._current_limit = self.INITIAL_CONCURRENCY
            self._cooldown_until_ts = 0.0
            self._last_growth_ts = 0.0
            self._last_active_ts = now
            self._sync_to_redis()
            return True
        return False

    @property
    def current_limit(self) -> int:
        with self._lock:
            self._sync_from_redis()
            self.check_idle_reset()
            return self._current_limit

    @property
    def in_flight(self) -> int:
        with self._lock:
            return self._in_flight

    def acquire(self, timeout: Optional[float] = None) -> bool:
        """
        Blocks until an in-flight slot is available within the current dynamic limit.
        """
        start_wait = time.time()
        with self._condition:
            while True:
                now = time.time()
                self._sync_from_redis()
                self.check_idle_reset(now)

                if self._in_flight < self._current_limit:
                    self._in_flight += 1
                    self._last_active_ts = now
                    self._sync_to_redis()
                    logger.debug(f"Slot acquired. In-flight: {self._in_flight}/{self._current_limit}")
                    return True

                wait_time = 0.2
                if timeout is not None:
                    remaining = timeout - (now - start_wait)
                    if remaining <= 0:
                        return False
                    wait_time = min(wait_time, remaining)

                self._condition.wait(timeout=wait_time)

    def release(self):
        """Releases an in-flight slot."""
        with self._condition:
            if self._in_flight > 0:
                self._in_flight -= 1
            self._last_active_ts = time.time()
            self._sync_to_redis()
            logger.debug(f"Slot released. In-flight: {self._in_flight}/{self._current_limit}")
            self._condition.notify_all()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.release()

    @property
    def in_flight(self) -> int:
        with self._lock:
            return self._in_flight

    @property
    def active_workers(self) -> int:
        return self.in_flight

    @property
    def current_concurrency(self) -> int:
        return self.current_limit

    @property
    def min_concurrency(self) -> int:
        return self.MIN_CONCURRENCY

    @property
    def max_concurrency(self) -> int:
        return self.MAX_CONCURRENCY

    @property
    def growth_interval_sec(self) -> float:
        return self.GROWTH_INTERVAL_SEC

    @property
    def cooldown_sec(self) -> float:
        return self.COOLDOWN_AFTER_HIT_SEC

    def on_success(self):
        self.report_success()

    def on_hard_error(self, error_code: int = 0, account_id: Optional[str] = None):
        self.report_hard_error(error_code=error_code, account_id=account_id)

    def report_success(self):
        """
        Additive Increase (AI):
        If outside 60s cooldown and >= 20s since last growth, increase concurrency by +1 up to MAX (8).
        """
        now = time.time()
        with self._condition:
            self._sync_from_redis()
            self.check_idle_reset(now)
            self._last_active_ts = now

            # Check cooldown
            if now < self._cooldown_until_ts:
                remaining_cd = self._cooldown_until_ts - now
                logger.debug(f"In cooldown for {remaining_cd:.1f}s. Cannot increase concurrency.")
                return

            # Check growth interval
            if now - self._last_growth_ts >= self.GROWTH_INTERVAL_SEC:
                if self._current_limit < self.MAX_CONCURRENCY:
                    old_limit = self._current_limit
                    self._current_limit += 1
                    self._last_growth_ts = now
                    self._sync_to_redis()
                    logger.info(f"🚀 AIMD Increase: Concurrency {old_limit} -> {self._current_limit}")
                    self._condition.notify_all()

    def report_hard_error(self, error_code: int = 0, account_id: Optional[str] = None):
        """
        Multiplicative Decrease (MD):
        Halve concurrency (down to MIN = 2) and activate 60s cooldown.
        """
        now = time.time()
        with self._condition:
            self._sync_from_redis()
            self._last_active_ts = now

            old_limit = self._current_limit
            self._current_limit = max(self.MIN_CONCURRENCY, self._current_limit // 2)
            self._cooldown_until_ts = now + self.COOLDOWN_AFTER_HIT_SEC
            self._last_growth_ts = now
            self._sync_to_redis()

            logger.warning(
                f"🛑 AIMD Decrease: Hit rate limit (code: {error_code}, acc: {account_id}). "
                f"Concurrency {old_limit} -> {self._current_limit}. Cooldown 60s."
            )
            self._condition.notify_all()
