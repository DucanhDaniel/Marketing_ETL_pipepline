"""
Facebook Rate Limit Coordinator
Shares rate limit state, throttle metrics, and backoff locks across threads and workers via Redis.
"""

import time
import json
import logging
from typing import Dict, Any, Optional, Tuple

logger = logging.getLogger("FacebookRateLimitCoordinator")


class FacebookRateLimitCoordinator:
    """
    Coordinates rate limiting across distributed workers:
    - Tracks app_usage_pct and account_usage_pct with TTL = 60s
    - Sets distributed locks when hard errors occur
    - Performs preflight checks so workers self-delay before hitting FB
    """

    USAGE_TTL_SEC: int = 60

    # Backoff times
    BACKOFF_APP_LIMIT_SEC: int = 300       # Code 4
    BACKOFF_USER_LIMIT_SEC: int = 300      # Code 17 / Subcode 2446079
    BACKOFF_INSIGHTS_LIMIT_SEC: int = 600  # Code 80000 / 80004
    BACKOFF_OTHER_LIMIT_SEC: int = 180     # Code 32, 613, 80001-80014...
    BACKOFF_CRITICAL_USAGE_SEC: int = 300  # Usage >= 95%
    BACKOFF_WARN_USAGE_SEC: int = 60       # Usage >= 75%

    def __init__(self, redis_client=None):
        self.redis = redis_client
        # In-memory fallback if Redis is unavailable
        self._local_locks: Dict[str, Tuple[float, str]] = {}
        self._local_usage: Dict[str, Tuple[float, float]] = {}

    # ==================== KEY HELPERS ====================

    @staticmethod
    def _app_usage_key(app_id: str) -> str:
        return f"fb:ratelimit:app:{app_id}:usage"

    @staticmethod
    def _app_lock_key(app_id: str) -> str:
        return f"fb:ratelimit:app:{app_id}:locked_until"

    @staticmethod
    def _account_usage_key(account_id: str) -> str:
        clean_id = account_id.replace("act_", "")
        return f"fb:ratelimit:acc:{clean_id}:usage"

    @staticmethod
    def _account_lock_key(account_id: str) -> str:
        clean_id = account_id.replace("act_", "")
        return f"fb:ratelimit:acc:{clean_id}:locked_until"

    # ==================== RECORD USAGE ====================

    def record_app_usage(self, app_id: str, usage_pct: float) -> Optional[int]:
        """
        Ghi nhận app usage và tự động khóa nếu chạm ngưỡng 75% hoặc 95%.
        Returns backoff seconds if locked, else None.
        """
        if not app_id:
            return None

        now = time.time()
        data = {"usage_pct": usage_pct, "updated_at": now}

        if self.redis:
            try:
                self.redis.set(self._app_usage_key(app_id), json.dumps(data), ex=self.USAGE_TTL_SEC)
            except Exception as e:
                logger.warning(f"Error saving app usage to Redis: {e}. Falling back to in-memory.")
                self.redis = None
                self._local_usage[f"app:{app_id}"] = (usage_pct, now)
        else:
            self._local_usage[f"app:{app_id}"] = (usage_pct, now)

        # Threshold checks
        if usage_pct >= 95.0:
            reason = f"App usage critical: {usage_pct}% >= 95%"
            self.lock_app(app_id, self.BACKOFF_CRITICAL_USAGE_SEC, reason)
            return self.BACKOFF_CRITICAL_USAGE_SEC
        elif usage_pct >= 75.0:
            reason = f"App usage warning: {usage_pct}% >= 75%"
            self.lock_app(app_id, self.BACKOFF_WARN_USAGE_SEC, reason)
            return self.BACKOFF_WARN_USAGE_SEC

        return None

    def record_account_usage(
        self,
        account_id: str,
        usage_pct: float,
        eta_seconds: int = 0
    ) -> Optional[int]:
        """
        Ghi nhận account insights usage và tự động khóa nếu chạm ngưỡng 75%, 95% hoặc có ETA.
        """
        if not account_id:
            return None

        now = time.time()
        data = {"usage_pct": usage_pct, "eta_seconds": eta_seconds, "updated_at": now}

        if self.redis:
            try:
                self.redis.set(self._account_usage_key(account_id), json.dumps(data), ex=self.USAGE_TTL_SEC)
            except Exception as e:
                logger.warning(f"Error saving account usage to Redis: {e}. Falling back to in-memory.")
                self.redis = None
                self._local_usage[f"acc:{account_id}"] = (usage_pct, now)
        else:
            self._local_usage[f"acc:{account_id}"] = (usage_pct, now)

        # Priority 1: explicit ETA from FB business use cases
        if eta_seconds > 0:
            reason = f"Account {account_id} requested ETA wait: {eta_seconds}s"
            self.lock_account(account_id, eta_seconds, reason)
            return eta_seconds

        # Priority 2: 95% threshold
        if usage_pct >= 95.0:
            reason = f"Account {account_id} insights usage critical: {usage_pct}% >= 95%"
            self.lock_account(account_id, self.BACKOFF_CRITICAL_USAGE_SEC, reason)
            return self.BACKOFF_CRITICAL_USAGE_SEC
        # Priority 3: 75% threshold
        elif usage_pct >= 75.0:
            reason = f"Account {account_id} insights usage warning: {usage_pct}% >= 75%"
            self.lock_account(account_id, self.BACKOFF_WARN_USAGE_SEC, reason)
            return self.BACKOFF_WARN_USAGE_SEC

        return None

    # ==================== LOCKING MECHANISM ====================

    def lock_app(self, app_id: str, backoff_seconds: int, reason: str):
        """Khóa toàn bộ App trong backoff_seconds."""
        if not app_id or backoff_seconds <= 0:
            return
        now = time.time()
        locked_until = now + backoff_seconds
        logger.warning(f"🔒 Locking App '{app_id}' for {backoff_seconds}s. Reason: {reason}")

        if self.redis:
            try:
                data = {"locked_until": locked_until, "reason": reason}
                self.redis.set(self._app_lock_key(app_id), json.dumps(data), ex=backoff_seconds)
            except Exception as e:
                logger.warning(f"Error locking app in Redis: {e}. Falling back to in-memory.")
                self.redis = None
                self._local_locks[f"app:{app_id}"] = (locked_until, reason)
        else:
            self._local_locks[f"app:{app_id}"] = (locked_until, reason)

    def lock_account(self, account_id: str, backoff_seconds: int, reason: str):
        """Khóa một account cụ thể trong backoff_seconds."""
        if not account_id or backoff_seconds <= 0:
            return
        now = time.time()
        locked_until = now + backoff_seconds
        logger.warning(f"🔒 Locking Account '{account_id}' for {backoff_seconds}s. Reason: {reason}")

        if self.redis:
            try:
                data = {"locked_until": locked_until, "reason": reason}
                self.redis.set(self._account_lock_key(account_id), json.dumps(data), ex=backoff_seconds)
            except Exception as e:
                logger.warning(f"Error locking account in Redis: {e}. Falling back to in-memory.")
                self.redis = None
                self._local_locks[f"acc:{account_id}"] = (locked_until, reason)
        else:
            self._local_locks[f"acc:{account_id}"] = (locked_until, reason)

    # ==================== ERROR DISPATCHER ====================

    def handle_error(
        self,
        error_code: int,
        error_subcode: Optional[int] = None,
        account_id: Optional[str] = None,
        app_id: Optional[str] = None
    ) -> int:
        """
        Phân loại mã lỗi, xác định thời gian backoff và khóa đối tượng tương ứng trên Redis.
        Returns: backoff_seconds.
        """
        # Code 4: App rate limit (Scope: App)
        if error_code == 4:
            backoff = self.BACKOFF_APP_LIMIT_SEC
            if app_id:
                self.lock_app(app_id, backoff, "App rate limit (Code: 4)")
            elif account_id:
                self.lock_account(account_id, backoff, "App rate limit (Code: 4)")
            return backoff

        # Code 17: User/account rate limit
        if error_code == 17:
            backoff = self.BACKOFF_USER_LIMIT_SEC
            reason = f"User rate limit (Code: 17, Subcode: {error_subcode})"
            if account_id:
                self.lock_account(account_id, backoff, reason)
            return backoff

        # Code 80000 / 80004: Ads Insights / Management rate limit
        if error_code in (80000, 80004):
            backoff = self.BACKOFF_INSIGHTS_LIMIT_SEC
            reason = f"Ads Insights limit (Code: {error_code})"
            if account_id:
                self.lock_account(account_id, backoff, reason)
            return backoff

        # Other codes (32, 613, 80001 - 80014...)
        backoff = self.BACKOFF_OTHER_LIMIT_SEC
        reason = f"Facebook rate limit (Code: {error_code}, Subcode: {error_subcode})"
        if account_id:
            self.lock_account(account_id, backoff, reason)
        elif app_id:
            self.lock_app(app_id, backoff, reason)
        return backoff

    # ==================== PREFLIGHT CHECK ====================

    def preflight_check(
        self,
        account_id: Optional[str] = None,
        app_id: Optional[str] = None
    ) -> Tuple[bool, float, str]:
        """
        Kiểm tra trước khi gọi request:
        Returns:
            (is_throttled, wait_seconds, reason)
        """
        now = time.time()

        # 1. Check App Lock first
        if app_id:
            locked, wait_sec, reason = self._check_lock(self._app_lock_key(app_id), f"app:{app_id}", now)
            if locked:
                return True, wait_sec, f"App locked: {reason}"

        # 2. Check Account Lock
        if account_id:
            locked, wait_sec, reason = self._check_lock(self._account_lock_key(account_id), f"acc:{account_id}", now)
            if locked:
                return True, wait_sec, f"Account locked: {reason}"

        return False, 0.0, ""

    def _check_lock(self, redis_key: str, local_key: str, now: float) -> Tuple[bool, float, str]:
        """Check lock status from Redis or in-memory fallback."""
        if self.redis:
            try:
                raw = self.redis.get(redis_key)
                if raw:
                    data = json.loads(raw)
                    locked_until = data.get("locked_until", 0.0)
                    if locked_until > now:
                        return True, locked_until - now, data.get("reason", "Locked")
            except Exception as e:
                logger.warning(f"Error reading lock from Redis: {e}. Falling back to in-memory.")
                self.redis = None

        # Fallback to local
        if local_key in self._local_locks:
            locked_until, reason = self._local_locks[local_key]
            if locked_until > now:
                return True, locked_until - now, reason

        return False, 0.0, ""
