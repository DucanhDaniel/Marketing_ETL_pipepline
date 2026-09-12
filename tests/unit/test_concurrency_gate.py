import unittest
from unittest.mock import MagicMock, patch
import sys
import os
import time

# Add project root to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))

from services.facebook.rate_limiter.concurrency_gate import FacebookConcurrencyGate


class TestFacebookConcurrencyGate(unittest.TestCase):
    def setUp(self):
        # In-memory gate (no redis)
        self.gate = FacebookConcurrencyGate(redis_client=None)

    def test_initial_values(self):
        """Verify default bounds and initial concurrency"""
        self.assertEqual(self.gate.min_concurrency, 2)
        self.assertEqual(self.gate.max_concurrency, 8)
        self.assertEqual(self.gate.current_concurrency, 6)
        self.assertEqual(self.gate.growth_interval_sec, 20.0)
        self.assertEqual(self.gate.cooldown_sec, 60.0)

    def test_additive_increase_interval(self):
        """Concurrency should only increase by +1 after >= 20s of success"""
        self.assertEqual(self.gate.current_concurrency, 6)
        
        # Immediate success (< 20s) -> no increase
        self.gate.on_success()
        self.assertEqual(self.gate.current_concurrency, 6)

        # Fast forward time by 21 seconds
        with patch('time.time', return_value=time.time() + 21):
            self.gate.on_success()
            self.assertEqual(self.gate.current_concurrency, 7)
            
            # Another success immediately -> no increase
            self.gate.on_success()
            self.assertEqual(self.gate.current_concurrency, 7)

        # Fast forward another 25 seconds
        with patch('time.time', return_value=time.time() + 46):
            self.gate.on_success()
            self.assertEqual(self.gate.current_concurrency, 8)

        # Capped at max_concurrency (8)
        with patch('time.time', return_value=time.time() + 80):
            self.gate.on_success()
            self.assertEqual(self.gate.current_concurrency, 8)

    def test_multiplicative_decrease_on_hard_error(self):
        """Hard error cuts concurrency in half (floor min 2) and triggers 60s cooldown"""
        self.gate._current_limit = 8
        
        self.gate.on_hard_error(error_code=4)
        self.assertEqual(self.gate.current_concurrency, 4)
        
        # During 60s cooldown, on_success should not grow concurrency
        with patch('time.time', return_value=time.time() + 30):
            self.gate.on_success()
            self.assertEqual(self.gate.current_concurrency, 4)

        # Another hard error halves 4 -> 2
        self.gate.on_hard_error(error_code=80000)
        self.assertEqual(self.gate.current_concurrency, 2)

        # Yet another hard error stays at min 2
        self.gate.on_hard_error(error_code=17)
        self.assertEqual(self.gate.current_concurrency, 2)

    def test_idle_reset(self):
        """If idle for > 30 minutes, reset to initial concurrency (6)"""
        self.gate._current_limit = 2
        
        # Simulate last activity 35 minutes ago
        past_time = time.time() - 2100
        self.gate._last_active_ts = past_time
        
        self.assertEqual(self.gate.current_concurrency, 6)

    def test_context_manager_acquisition(self):
        """Context manager increments and decrements active_workers"""
        self.assertEqual(self.gate.active_workers, 0)
        with self.gate:
            self.assertEqual(self.gate.active_workers, 1)
        self.assertEqual(self.gate.active_workers, 0)

    def test_redis_sync(self):
        """Test synchronization when Redis is available"""
        mock_redis = MagicMock()
        mock_redis.get.side_effect = lambda k: "7" if k == "fb:concurrency:limit" else None
        
        gate_with_redis = FacebookConcurrencyGate(redis_client=mock_redis)
        self.assertEqual(gate_with_redis.current_concurrency, 7)
        self.assertIn(unittest.mock.call("fb:concurrency:limit"), mock_redis.get.call_args_list)

        # When halving, should write to Redis
        gate_with_redis.on_hard_error(error_code=4)
        mock_redis.pipeline.assert_called()


if __name__ == '__main__':
    unittest.main()
