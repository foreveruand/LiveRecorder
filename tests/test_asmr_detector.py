import unittest
from unittest.mock import patch

try:
    import numpy as np
    import asmr_detector as detector
except ModuleNotFoundError as exc:
    if exc.name not in ("numpy", "cv2"):
        raise
    raise unittest.SkipTest("ASMR optional dependencies missing") from exc


class DetectorTests(unittest.TestCase):
    @patch.dict("os.environ", {"EMBY_URL": "env-url", "EMBY_TOKEN": "env-token"})
    def test_emby_overrides(self):
        parser = detector.build_parser()
        args = parser.parse_args(["video.mkv"])
        self.assertTrue(args.emby_url == "env-url" and args.emby_token == "env-token")
        args = parser.parse_args(["video.mkv", "--emby-url", "cli", "--emby-token", "override"])
        self.assertEqual((args.emby_url, args.emby_token), ("cli", "override"))

    def test_single_ear_spike_and_sustained_burst(self):
        pcm = np.full((30 * 16000, 2), 240, dtype="<i2")
        pcm[159950:160350, 1] = 30000
        pcm[320000:368000, 0] = 12000
        onset, events = detector.scan_pcm([pcm[:159999], pcm[159999:]], 40)
        self.assertIsNone(onset)
        self.assertEqual(len(events), 2)
        self.assertAlmostEqual(events[0][0], 50, delta=0.05)
        self.assertAlmostEqual(events[1][1], 63, delta=0.25)
        plan = detector.chapter_plan(40, 70, onset, events)
        self.assertEqual([s for s, _ in plan], [0, 40, 44, 51, 55, 64, 70])

    def test_quiet_restart_and_sustained_drop(self):
        pcm = np.zeros((60 * 16000, 2), dtype="<i2")
        pcm[160000:320000] = 600
        self.assertEqual(detector.scan_pcm([pcm], 0)[1], [])
        pcm[:320000] = 3000
        pcm[320000:] = 400
        self.assertEqual(detector.scan_pcm([pcm], 0), (20, []))

    def test_long_burst_retains_recovery_and_ignores_repeated_taps(self):
        pcm = np.full((50 * 16000, 2), 180, dtype="<i2")
        pcm[160000:640000, 1] = 10000
        events = detector.scan_pcm([pcm], 0)[1]
        self.assertAlmostEqual(events[0][1], 40, delta=0.2)
        pcm[:] = 180
        for sec in range(10, 31):
            pcm[sec * 16000:sec * 16000 + 400] = 19000
        self.assertEqual(detector.scan_pcm([pcm], 0)[1], [])
    def test_cache_is_per_file(self):
        for path, dark in (("a", True), ("b", False)):
            extractor = detector.FrameExtractor(path)
            frame = np.full((40, 40, 3), 0 if dark else 150, dtype=np.uint8)
            with patch.object(extractor, "get_frame", return_value=frame), patch.object(detector.OcrEngine, "read", return_value=""):
                self.assertEqual(detector._ocr_is_end_frame(detector.OcrEngine(), extractor, 1)[0], dark)
