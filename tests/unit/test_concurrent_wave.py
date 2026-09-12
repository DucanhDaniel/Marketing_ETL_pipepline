import unittest
from unittest.mock import MagicMock, patch
import sys
import os

# Add project root to path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))

from services.facebook.base_processor import FacebookAdsBaseReporter


class TestConcurrentWaveExecution(unittest.TestCase):
    @patch.object(FacebookAdsBaseReporter, '_validate_access_token')
    def setUp(self, mock_validate):
        self.reporter = FacebookAdsBaseReporter(
            access_token="fake_token",
            redis_client=False
        )

    @patch.object(FacebookAdsBaseReporter, '_execute_single_batch')
    def test_execute_wave_concurrency_and_ordering(self, mock_execute_single):
        """
        Verify that _execute_wave processes batches concurrently and recombines
        responses in the exact original batch order.
        """
        # Create 5 batches (10 requests with batch_size=2)
        mock_requests = [{"url": f"https://graph.facebook.com/v24.0/act_12345/insights?page={i}"} for i in range(10)]
        
        # Simulate batch responses
        def side_effect(urls_for_batch, batch_metadata, batch_number, wave_number):
            return [{"batch_num": batch_number, "url": u} for u in urls_for_batch]

        mock_execute_single.side_effect = side_effect

        results = self.reporter._execute_wave(
            requests_for_wave=mock_requests,
            batch_size=2,
            sleep_time=0.1,
            wave_number=1
        )

        # 10 requests total across 5 batches
        self.assertEqual(len(results), 10)
        
        # Check ordering: batch 1 items, then batch 2, ..., batch 5
        for idx, item in enumerate(results):
            expected_batch = (idx // 2) + 1
            self.assertEqual(item["batch_num"], expected_batch)

    @patch('time.sleep')
    @patch.object(FacebookAdsBaseReporter, '_execute_single_batch')
    def test_execute_wave_preflight_throttle(self, mock_execute_single, mock_sleep):
        """
        Verify that if RateLimitCoordinator reports throttled state in preflight,
        the batch task sleeps before calling Facebook.
        """
        mock_requests = [{"url": "https://graph.facebook.com/v24.0/act_99999/insights"}]
        mock_execute_single.return_value = [{"status": 200}]

        # Set coordinator to throttle act_99999 for 15s
        self.reporter.rate_limit_coordinator.lock_account("act_99999", 15, "Test Lock")

        results = self.reporter._execute_wave(
            requests_for_wave=mock_requests,
            batch_size=1,
            sleep_time=0.1,
            wave_number=1
        )

        self.assertEqual(len(results), 1)
        # Sleep should have been called with approximately 15s
        mock_sleep.assert_called()
        slept_time = mock_sleep.call_args[0][0]
        self.assertGreater(slept_time, 10.0)
        self.assertLessEqual(slept_time, 15.0)

    @patch.object(FacebookAdsBaseReporter, '_execute_single_batch')
    def test_concurrency_gate_acquisition_during_wave(self, mock_execute_single):
        """
        Verify that concurrency gate acquire and release are triggered for batches.
        """
        mock_requests = [
            {"url": "https://graph.facebook.com/v24.0/act_1/insights"},
            {"url": "https://graph.facebook.com/v24.0/act_2/insights"},
        ]
        mock_execute_single.return_value = [{"status": 200}]

        spy_acquire = MagicMock(wraps=self.reporter.concurrency_gate.acquire)
        spy_release = MagicMock(wraps=self.reporter.concurrency_gate.release)
        self.reporter.concurrency_gate.acquire = spy_acquire
        self.reporter.concurrency_gate.release = spy_release

        self.reporter._execute_wave(
            requests_for_wave=mock_requests,
            batch_size=1,
            sleep_time=0.1,
            wave_number=1
        )

        self.assertEqual(spy_acquire.call_count, 2)
        self.assertEqual(spy_release.call_count, 2)


if __name__ == '__main__':
    unittest.main()
