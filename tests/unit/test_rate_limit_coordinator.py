import unittest
from unittest.mock import MagicMock
import sys
import os
import time
import json

# Add project root to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))

from services.facebook.rate_limiter.rate_limit_coordinator import (
    FacebookRateLimitCoordinator,
)


class TestFacebookRateLimitCoordinator(unittest.TestCase):
    def setUp(self):
        self.mock_redis = MagicMock()
        self.coordinator = FacebookRateLimitCoordinator(redis_client=self.mock_redis)

    def test_record_app_usage_with_redis(self):
        """Verify app usage recorded in Redis with 60s TTL"""
        self.coordinator.record_app_usage("app123", 50.0)
        self.mock_redis.set.assert_called_with(
            "fb:ratelimit:app:app123:usage",
            unittest.mock.ANY,
            ex=FacebookRateLimitCoordinator.USAGE_TTL_SEC
        )

    def test_record_account_usage_with_redis(self):
        """Verify account usage recorded in Redis with 60s TTL"""
        self.coordinator.record_account_usage("act_999", 50.0)
        self.mock_redis.set.assert_called_with(
            "fb:ratelimit:acc:999:usage",
            unittest.mock.ANY,
            ex=FacebookRateLimitCoordinator.USAGE_TTL_SEC
        )

    def test_error_code_backoffs_and_locks(self):
        """Verify backoff duration and locking per error code"""
        # Code 4 -> App level lock 300s
        backoff_4 = self.coordinator.handle_error(error_code=4, app_id="app_1")
        self.assertEqual(backoff_4, 300)
        self.mock_redis.set.assert_called_with(
            "fb:ratelimit:app:app_1:locked_until",
            unittest.mock.ANY,
            ex=300
        )

        # Code 17 -> Account level lock 300s
        backoff_17 = self.coordinator.handle_error(error_code=17, account_id="act_111")
        self.assertEqual(backoff_17, 300)
        self.mock_redis.set.assert_called_with(
            "fb:ratelimit:acc:111:locked_until",
            unittest.mock.ANY,
            ex=300
        )

        # Code 80000 -> Account level lock 600s
        backoff_80k = self.coordinator.handle_error(error_code=80000, account_id="act_222")
        self.assertEqual(backoff_80k, 600)
        self.mock_redis.set.assert_called_with(
            "fb:ratelimit:acc:222:locked_until",
            unittest.mock.ANY,
            ex=600
        )

        # Code 80004 -> Account level lock 600s
        backoff_80004 = self.coordinator.handle_error(error_code=80004, account_id="act_222")
        self.assertEqual(backoff_80004, 600)

        # Code 613 (Other) -> 180s
        backoff_613 = self.coordinator.handle_error(error_code=613, account_id="act_333")
        self.assertEqual(backoff_613, 180)
        self.mock_redis.set.assert_called_with(
            "fb:ratelimit:acc:333:locked_until",
            unittest.mock.ANY,
            ex=180
        )

    def test_usage_threshold_auto_locks(self):
        """Threshold >= 95% locks for 300s, >= 75% locks for 60s"""
        # App usage 96% -> 300s lock
        b95 = self.coordinator.record_app_usage("app_1", 96.0)
        self.assertEqual(b95, 300)
        self.mock_redis.set.assert_called_with(
            "fb:ratelimit:app:app_1:locked_until",
            unittest.mock.ANY,
            ex=300
        )

        # Account usage 78% -> 60s lock
        b75 = self.coordinator.record_account_usage("act_555", 78.0)
        self.assertEqual(b75, 60)
        self.mock_redis.set.assert_called_with(
            "fb:ratelimit:acc:555:locked_until",
            unittest.mock.ANY,
            ex=60
        )

        # Account usage with explicit ETA -> ETA wait
        b_eta = self.coordinator.record_account_usage("act_555", 70.0, eta_seconds=150)
        self.assertEqual(b_eta, 150)
        self.mock_redis.set.assert_called_with(
            "fb:ratelimit:acc:555:locked_until",
            unittest.mock.ANY,
            ex=150
        )

    def test_preflight_check(self):
        """Preflight check inspects app and account locks"""
        now = time.time()
        
        # Scenario 1: Not locked
        self.mock_redis.get.return_value = None
        throttled, wait_sec, reason = self.coordinator.preflight_check(account_id="act_1", app_id="app_1")
        self.assertFalse(throttled)
        self.assertEqual(wait_sec, 0.0)

        # Scenario 2: Account is locked until now + 45s
        def mock_redis_get(key):
            if "fb:ratelimit:acc:1:locked_until" in key:
                return json.dumps({"locked_until": now + 45.0, "reason": "Testing lock"})
            return None
        self.mock_redis.get.side_effect = mock_redis_get

        throttled, wait_sec, reason = self.coordinator.preflight_check(account_id="act_1", app_id="app_1")
        self.assertTrue(throttled)
        self.assertGreater(wait_sec, 40.0)
        self.assertIn("Testing lock", reason)

    def test_in_memory_fallback(self):
        """Coordinator functions in-memory when Redis is None"""
        mem_coordinator = FacebookRateLimitCoordinator(redis_client=None)

        mem_coordinator.handle_error(error_code=80000, account_id="act_test")
        
        throttled, wait_sec, reason = mem_coordinator.preflight_check(account_id="act_test")
        self.assertTrue(throttled)
        self.assertGreater(wait_sec, 590)
        self.assertLessEqual(wait_sec, 600)

        # Different account not throttled
        throttled_other, _, _ = mem_coordinator.preflight_check(account_id="act_other")
        self.assertFalse(throttled_other)


if __name__ == '__main__':
    unittest.main()
