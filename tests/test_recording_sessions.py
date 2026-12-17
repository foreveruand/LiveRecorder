import asyncio
import shutil
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

from loguru import logger

from live_recorder import LiveRecoder, TranscodeQueue, recording_sessions

FFPROBE_HEVC_JSON = (
    '{"streams": [{"codec_type": "video", "codec_name": "hevc"}],'
    ' "format": {"format_name": "matroska,webm"}}'
)


class RecordingSessionTests(unittest.TestCase):
    def setUp(self):
        logger.disable("live_recorder")
        TranscodeQueue._registry.clear()
        recording_sessions.clear()
        self.tmpdir = Path(tempfile.mkdtemp())
        self.recorder = LiveRecoder(
            {
                "output": str(self.tmpdir / "output"),
                "tempfolder": str(self.tmpdir / "temp"),
                "format": "mp4",
            },
            {
                "platform": "Bilibili",
                "id": "1207185",
                "name": "qianqian",
            },
        )

    def tearDown(self):
        asyncio.run(self.recorder.client.aclose())
        recording_sessions.clear()
        TranscodeQueue._registry.clear()
        shutil.rmtree(self.tmpdir, ignore_errors=True)
        logger.enable("live_recorder")

    def write_part(self, path: Path, size_mb: int = 11):
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("wb") as f:
            f.truncate(size_mb * 1024 * 1024)

    def test_session_reuses_filename_and_increments_part_names(self):
        session = self.recorder.start_or_get_recording_session(
            "https://live.bilibili.com/1207185",
            "live title",
            "flv",
            datetime(2026, 6, 14, 22, 39, 55),
        )
        same_session = self.recorder.start_or_get_recording_session(
            "https://live.bilibili.com/1207185",
            "new title ignored",
            "flv",
            datetime(2026, 6, 15, 0, 12, 9),
        )

        self.assertIs(session, same_session)
        self.assertEqual(
            session.filename,
            "[2026.06.14 22.39.55][Bilibili][qianqian]live title.mp4",
        )
        self.assertEqual(session.next_part_path().name, "part-0001.flv")
        self.assertEqual(session.next_part_path().name, "part-0002.flv")

    def test_finish_session_concat_moves_output_and_deletes_parts(self):
        url = "https://live.bilibili.com/1207185"
        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        part1 = session.next_part_path()
        part2 = session.next_part_path()
        self.write_part(part1)
        self.write_part(part2)
        session.parts.extend([part1, part2])

        def fake_run():
            (session.parts_dir / session.filename).write_bytes(b"final")

        with mock.patch("live_recorder.ffmpeg.input") as ffmpeg_input:
            ffmpeg_input.return_value.output.return_value.global_args.return_value.run.side_effect = (
                fake_run
            )
            self.recorder.finish_recording_session(url)

        output_path = self.tmpdir / "output" / session.filename
        self.assertTrue(output_path.exists())
        self.assertFalse(session.parts_dir.exists())
        self.assertNotIn(self.recorder.get_recording_key(url), recording_sessions)

    def test_finish_session_keeps_parts_when_ffmpeg_fails(self):
        url = "https://live.bilibili.com/1207185"
        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        part1 = session.next_part_path()
        part2 = session.next_part_path()
        self.write_part(part1)
        self.write_part(part2)
        session.parts.extend([part1, part2])

        with mock.patch("live_recorder.ffmpeg.input") as ffmpeg_input:
            ffmpeg_input.return_value.output.return_value.global_args.return_value.run.side_effect = RuntimeError(
                "ffmpeg failed"
            )
            self.recorder.finish_recording_session(url)

        self.assertTrue(part1.exists())
        self.assertTrue(part2.exists())
        self.assertTrue(session.parts_dir.exists())
        self.assertIn(self.recorder.get_recording_key(url), recording_sessions)

    def test_disabled_period_finishes_pending_session_before_sleep(self):
        url = "https://live.bilibili.com/1207185"
        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        part1 = session.next_part_path()
        self.write_part(part1)
        session.parts.append(part1)

        self.recorder.disable_hours = "00:00-23:59"

        def fake_run():
            (session.parts_dir / session.filename).write_bytes(b"final")

        with (
            mock.patch("live_recorder.ffmpeg.input") as ffmpeg_input,
            mock.patch("asyncio.sleep", side_effect=asyncio.CancelledError),
        ):
            ffmpeg_input.return_value.output.return_value.global_args.return_value.run.side_effect = (
                fake_run
            )
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(self.recorder.start())

        output_path = self.tmpdir / "output" / session.filename
        self.assertTrue(output_path.exists())
        self.assertFalse(session.parts_dir.exists())
        self.assertNotIn(self.recorder.get_recording_key(url), recording_sessions)

    def test_recover_orphan_recording_sessions_from_parts_dir(self):
        stem = "[2026.06.14 22.39.55][Bilibili][qianqian]live title"
        parts_dir = self.tmpdir / "temp" / f"{stem}.parts"
        part1 = parts_dir / "part-0001.flv"
        part2 = parts_dir / "part-0002.flv"
        self.write_part(part1)
        self.write_part(part2)

        def fake_run():
            (parts_dir / f"{stem}.mp4").write_bytes(b"final")

        with mock.patch("live_recorder.ffmpeg.input") as ffmpeg_input:
            ffmpeg_input.return_value.output.return_value.global_args.return_value.run.side_effect = (
                fake_run
            )
            self.recorder.recover_orphan_recording_sessions()

        output_path = self.tmpdir / "output" / f"{stem}.mp4"
        self.assertTrue(output_path.exists())
        self.assertFalse(parts_dir.exists())
        self.assertEqual({}, recording_sessions)

    def test_recover_orphan_keeps_parts_and_clears_session_when_ffmpeg_fails(self):
        stem = "[2026.06.14 22.39.55][Bilibili][qianqian]live title"
        parts_dir = self.tmpdir / "temp" / f"{stem}.parts"
        part1 = parts_dir / "part-0001.flv"
        self.write_part(part1)

        with mock.patch("live_recorder.ffmpeg.input") as ffmpeg_input:
            ffmpeg_input.return_value.output.return_value.global_args.return_value.run.side_effect = RuntimeError(
                "ffmpeg failed"
            )
            self.recorder.recover_orphan_recording_sessions()

        self.assertTrue(part1.exists())
        self.assertTrue(parts_dir.exists())
        self.assertFalse((parts_dir / f"{stem}.mp4").exists())
        self.assertEqual({}, recording_sessions)

    def test_recover_orphan_skips_failed_marker(self):
        stem = "[2026.06.14 22.39.55][Bilibili][qianqian]live title"
        parts_dir = self.tmpdir / "temp" / f"{stem}.parts"
        part1 = parts_dir / "part-0001.flv"
        self.write_part(part1)
        (parts_dir / ".recover_failed").write_text("failed\n", encoding="utf-8")

        with mock.patch("live_recorder.ffmpeg.input") as ffmpeg_input:
            self.recorder.recover_orphan_recording_sessions()

        ffmpeg_input.assert_not_called()
        self.assertTrue(part1.exists())
        self.assertTrue(parts_dir.exists())
        self.assertEqual({}, recording_sessions)

    def test_finish_session_enqueues_transcode_when_enabled(self):
        url = "https://live.bilibili.com/1207185"
        recorder = LiveRecoder(
            {
                "output": str(self.tmpdir / "output"),
                "tempfolder": str(self.tmpdir / "temp"),
                "format": "mp4",
                "nfo_mode": "movie",
                "transcode_enabled": True,
                "transcode_delete_source": False,
            },
            {"platform": "Bilibili", "id": "1207185", "name": "qianqian"},
        )
        session = recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        part1 = session.next_part_path()
        part2 = session.next_part_path()
        self.write_part(part1)
        self.write_part(part2)
        session.parts.extend([part1, part2])
        queue = TranscodeQueue.get(recorder.config)

        def fake_run(cmd, log_path):
            Path(cmd[-1]).write_bytes(b"mkv")
            return 0

        with (
            mock.patch("live_recorder.ffmpeg.input") as ffmpeg_input,
            mock.patch.object(
                TranscodeQueue, "run_ffmpeg", side_effect=fake_run
            ) as run_ffmpeg,
            mock.patch.object(
                TranscodeQueue, "probe_source_kbps", return_value=6000
            ),
            mock.patch(
                "live_recorder.subprocess.run",
                return_value=mock.Mock(returncode=0, stdout=FFPROBE_HEVC_JSON),
            ),
        ):
            ffmpeg_input.return_value.output.return_value.global_args.return_value.run.side_effect = (
                lambda: (session.parts_dir / session.filename).write_bytes(b"final")
            )
            recorder.finish_recording_session(url)
            queue.job_queue.join()

        run_ffmpeg.assert_called_once()
        output_path = self.tmpdir / "output" / session.filename
        self.assertFalse(output_path.exists())
        mkv_path = output_path.with_suffix(".mkv")
        self.assertTrue(mkv_path.exists())
        self.assertTrue(mkv_path.with_suffix(".nfo").exists())
        self.assertFalse(session.parts_dir.exists())
        self.assertNotIn(recorder.get_recording_key(url), recording_sessions)


if __name__ == "__main__":
    unittest.main()
