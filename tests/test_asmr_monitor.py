import subprocess
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import asmr_monitor


class ProcessVideoResultTests(unittest.TestCase):
    def setUp(self):
        self.state = Mock()
        self.common_patches = [
            patch.object(asmr_monitor, "is_file_recording", return_value=False),
            patch.object(asmr_monitor, "wait_for_emby_item", return_value=True),
        ]
        for mocked in self.common_patches:
            mocked.start()
            self.addCleanup(mocked.stop)

    @patch.object(asmr_monitor.subprocess, "run")
    def test_success_records_times_from_result_line(self, run):
        run.return_value = SimpleNamespace(
            returncode=0,
            stdout='progress output\nASMR_RESULT={"start_sec": 123, "end_sec": 456}\n',
            stderr="",
        )

        result = asmr_monitor.process_video_file(
            "/record/video.mkv", "detector.py", "library.db", "http://emby", "token", self.state
        )

        self.assertTrue(result)
        self.assertNotIn("--emby-token", run.call_args.args[0])
        self.assertNotIn("--emby-url", run.call_args.args[0])
        self.assertEqual(run.call_args.kwargs["env"]["EMBY_TOKEN"], "token")
        self.state.mark_success.assert_called_once_with("/record/video.mkv", 123, 456)
        self.state.mark_failed.assert_not_called()

    def test_invalid_or_missing_result_never_marks_success(self):
        outputs = [
            "ordinary output without result",
            'ASMR_RESULT=[{"start_sec": 1, "end_sec": 2}]',
            'ASMR_RESULT={"start_sec": "1", "end_sec": 2}',
            'ASMR_RESULT={"start_sec": 1, "end_sec": true}',
            'ASMR_RESULT={"start_sec": 1}',
            'prefix ASMR_RESULT={"start_sec": 1, "end_sec": 2}',
            'ASMR_RESULT={not json}',
        ]
        for stdout in outputs:
            with self.subTest(stdout=stdout), patch.object(
                asmr_monitor.subprocess,
                "run",
                return_value=SimpleNamespace(returncode=0, stdout=stdout, stderr=""),
            ):
                state = Mock()
                result = asmr_monitor.process_video_file(
                    "/record/video.mkv", "detector.py", "library.db", "http://emby", "token", state
                )
                self.assertFalse(result)
                state.mark_success.assert_not_called()
                state.mark_failed.assert_called_once()

    @patch.object(asmr_monitor.subprocess, "run")
    def test_nonzero_exit_does_not_read_as_success(self, run):
        run.return_value = SimpleNamespace(
            returncode=1,
            stdout='ASMR_RESULT={"start_sec": 1, "end_sec": 2}',
            stderr="failed",
        )
        result = asmr_monitor.process_video_file(
            "/record/video.mkv", "detector.py", "library.db", "http://emby", "token", self.state
        )
        self.assertFalse(result)
        self.state.mark_success.assert_not_called()
        self.state.mark_failed.assert_called_once()


if __name__ == "__main__":
    unittest.main()
