import asyncio
import shutil
import tempfile
import time
import unittest
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from unittest import mock

from loguru import logger

from live_recorder import LiveRecoder, TranscodeJob, TranscodeQueue

FFPROBE_HEVC_JSON = (
    '{"streams": [{"codec_type": "video", "codec_name": "hevc"}],'
    ' "format": {"format_name": "matroska,webm"}}'
)
FFPROBE_H264_JSON = (
    '{"streams": [{"codec_type": "video", "codec_name": "h264"}],'
    ' "format": {"format_name": "matroska,webm"}}'
)


def fake_ffmpeg_success(cmd, log_path):
    Path(cmd[-1]).write_bytes(b"mkvdata")
    return 0


class TranscodeQueueTests(unittest.TestCase):
    def setUp(self):
        logger.disable("live_recorder")
        TranscodeQueue._registry.clear()
        self.tmpdir = Path(tempfile.mkdtemp())
        self.config = {
            "output": str(self.tmpdir / "output"),
            "tempfolder": str(self.tmpdir / "temp"),
            "format": "mp4",
            "nfo_mode": "movie",
            "transcode_enabled": True,
            "transcode_delete_source": False,
            "transcode_qsv_device": "/dev/dri/renderD129",
            "transcode_bitrate_percent": 65,
        }
        self.queue = TranscodeQueue.get(self.config)
        self.recorder = LiveRecoder(
            self.config, {"platform": "Bilibili", "id": "1207185", "name": "qianqian"}
        )

    def tearDown(self):
        asyncio.run(self.recorder.client.aclose())
        TranscodeQueue._registry.clear()
        shutil.rmtree(self.tmpdir, ignore_errors=True)
        logger.enable("live_recorder")

    @contextmanager
    def success_mocks(self):
        with (
            mock.patch.object(
                TranscodeQueue, "run_ffmpeg", side_effect=fake_ffmpeg_success
            ),
            mock.patch.object(TranscodeQueue, "probe_source_kbps", return_value=6000),
            mock.patch.object(TranscodeQueue, "probe_audio_kbps", return_value=321),
            mock.patch(
                "live_recorder.subprocess.run",
                return_value=mock.Mock(returncode=0, stdout=FFPROBE_HEVC_JSON),
            ),
        ):
            yield

    def make_source(self, name="live.mp4"):
        source = self.tmpdir / "temp" / name
        source.parent.mkdir(parents=True, exist_ok=True)
        with source.open("wb") as f:
            f.truncate(1024)
        return source

    def enqueue_source(self, recorder=None, name="live.mp4"):
        recorder = recorder or self.recorder
        source = self.make_source(name)
        return recorder.finalize_recorded_file(
            source, source.name, "live title", datetime(2026, 6, 14, 22, 39, 55)
        )

    def load_job(self):
        job_dirs = [d for d in self.queue.root.iterdir() if (d / "job.json").exists()]
        self.assertEqual(1, len(job_dirs))
        return TranscodeJob.load(job_dirs[0])

    def test_get_returns_none_when_disabled(self):
        config = {k: v for k, v in self.config.items() if k != "transcode_enabled"}
        self.assertIsNone(TranscodeQueue.get(config))
        config["transcode_enabled"] = False
        self.assertIsNone(TranscodeQueue.get(config))

    def test_resolve_binary_prefers_existing_jellyfin_ffmpeg(self):
        fake_ffmpeg = self.tmpdir / "fake-ffmpeg"
        fake_ffmpeg.write_bytes(b"#!/bin/sh\n")
        fake_ffmpeg.chmod(0o755)
        self.assertEqual(
            str(fake_ffmpeg), TranscodeQueue.resolve_binary(str(fake_ffmpeg), "ffmpeg")
        )
        self.assertEqual(
            "ffmpeg",
            TranscodeQueue.resolve_binary(str(self.tmpdir / "missing"), "ffmpeg"),
        )

    def test_build_ffmpeg_cmd_uses_resolved_binary_and_qsv_args(self):
        cmd = self.queue.build_ffmpeg_cmd(
            Path("source.mp4"), Path("output.mkv.part"), 1300, 321
        )
        self.assertEqual(self.queue.ffmpeg, cmd[0])
        for flag in (
            "-qsv_device",
            "/dev/dri/renderD129",
            "-c:v",
            "h264",
            "-c:v",
            "hevc_qsv",
            "-low_power",
            "1",
            "-b:v",
            "1300k",
            "-c:a",
            "aac",
            "-b:a",
            "321k",
            "-f",
            "matroska",
        ):
            self.assertIn(flag, cmd)
        # 跨分辨率录制回归：QSV 硬解输出的显存帧无法在分辨率变化时重建滤镜链
        self.assertNotIn("-hwaccel", cmd)
        self.assertNotIn("h264_qsv", cmd)

    def test_probe_audio_kbps_reads_source_audio_bitrate(self):
        with mock.patch(
            "live_recorder.subprocess.run",
            return_value=mock.Mock(
                returncode=0,
                stdout=(
                    '{"streams": [{"codec_type": "audio", "bit_rate": "321236"}]}'
                ),
            ),
        ):
            self.assertEqual(321, self.queue.probe_audio_kbps(Path("source.mp4")))

    def test_probe_audio_kbps_falls_back_to_default(self):
        with mock.patch(
            "live_recorder.subprocess.run",
            return_value=mock.Mock(returncode=0, stdout='{"streams": []}'),
        ):
            self.assertEqual(
                TranscodeQueue.DEFAULT_AUDIO_KBPS,
                self.queue.probe_audio_kbps(Path("source.mp4")),
            )

    def test_enqueue_moves_source_into_job_dir_with_metadata(self):
        self.assertIsNone(self.enqueue_source())
        self.assertFalse((self.tmpdir / "temp" / "live.mp4").exists())
        job = self.load_job()
        self.assertEqual("pending", job.status)
        self.assertEqual("live.mp4", job.source_name)
        self.assertEqual("live title", job.title)
        self.assertEqual("2026-06-14T22:39:55", job.recorded_at)
        self.assertEqual(str(self.tmpdir / "output" / "live.mkv"), job.output_path)
        self.assertFalse(job.delete_source)
        self.assertEqual("movie", job.nfo_mode)
        self.assertTrue(job.source_path.exists())
        self.assertTrue(job.source_path.with_name("source.mp4").exists())

    def test_queue_root_ignores_per_user_tempfolder(self):
        user_recorder = LiveRecoder(
            self.config,
            {
                "platform": "Bilibili",
                "id": "999",
                "name": "other",
                "tempfolder": str(self.tmpdir / "user_temp"),
            },
        )
        with self.success_mocks():
            self.enqueue_source(user_recorder, name="user.mp4")
            self.queue.job_queue.join()
        self.assertTrue(
            any(
                (d / "source.mp4").exists()
                for d in self.queue.root.iterdir()
                if d.is_dir()
            )
        )
        self.assertFalse((self.tmpdir / "user_temp" / ".transcode_queue").exists())

    def test_worker_completes_job_and_publishes_mkv(self):
        with self.success_mocks():
            self.enqueue_source()
            self.queue.job_queue.join()
        job = self.load_job()
        final_path = Path(job.output_path)
        self.assertEqual("completed", job.status)
        self.assertEqual("", job.error)
        self.assertTrue(final_path.exists())
        self.assertEqual("live.mkv", final_path.name)
        self.assertFalse(job.part_path.exists())
        self.assertTrue(job.source_path.exists())
        self.assertTrue(final_path.with_suffix(".nfo").exists())
        self.assertEqual([], list(final_path.parent.glob("*.mp4")))

    def test_failed_job_when_ffmpeg_fails(self):
        with (
            mock.patch.object(TranscodeQueue, "run_ffmpeg", return_value=1),
            mock.patch.object(TranscodeQueue, "probe_source_kbps", return_value=6000),
            mock.patch.object(TranscodeQueue, "probe_audio_kbps", return_value=321),
        ):
            self.enqueue_source()
            self.queue.job_queue.join()
        job = self.load_job()
        self.assertEqual("failed", job.status)
        self.assertIn("退出码", job.error)
        self.assertTrue(job.source_path.exists())
        self.assertFalse(job.part_path.exists())
        self.assertFalse(Path(job.output_path).exists())

    def test_validation_failure_marks_failed_and_cleans_part(self):
        with (
            mock.patch.object(
                TranscodeQueue, "run_ffmpeg", side_effect=fake_ffmpeg_success
            ),
            mock.patch.object(TranscodeQueue, "probe_source_kbps", return_value=6000),
            mock.patch(
                "live_recorder.subprocess.run",
                return_value=mock.Mock(returncode=0, stdout=FFPROBE_H264_JSON),
            ),
        ):
            self.enqueue_source()
            self.queue.job_queue.join()
        job = self.load_job()
        self.assertEqual("failed", job.status)
        self.assertIn("hevc", job.error)
        self.assertTrue(job.source_path.exists())
        self.assertFalse(job.part_path.exists())
        self.assertFalse(Path(job.output_path).exists())

    def test_delete_source_true_removes_source_after_success(self):
        self.queue.config["transcode_delete_source"] = True
        with self.success_mocks():
            self.enqueue_source()
            self.queue.job_queue.join()
        job = self.load_job()
        self.assertEqual("completed", job.status)
        self.assertFalse(job.source_path.exists())
        self.assertTrue(Path(job.output_path).exists())

    def test_recover_resets_running_to_pending_and_continues(self):
        job_dir = self.queue.root / "20260614-223955-deadbeef"
        job_dir.mkdir(parents=True)
        job = TranscodeJob(
            job_dir=job_dir,
            status="running",
            source_name="live.mp4",
            title="live title",
            recorded_at=datetime(2026, 6, 14, 22, 39, 55).isoformat(),
            output_path=str(self.tmpdir / "output" / "live.mkv"),
            nfo_mode=None,
        )
        job.save()
        job.source_path.write_bytes(b"source")
        job.part_path.write_bytes(b"partial")

        with mock.patch.object(TranscodeQueue, "enqueue_path") as enqueue_path:
            self.queue.recover()
        enqueue_path.assert_called_once_with(job_dir)
        reset_job = TranscodeJob.load(job_dir)
        self.assertEqual("pending", reset_job.status)
        self.assertFalse(job.part_path.exists())
        self.assertTrue(job.source_path.exists())

        with self.success_mocks():
            self.queue.process_with_lock(job_dir)
        self.assertEqual("completed", TranscodeJob.load(job_dir).status)
        self.assertTrue(Path(job.output_path).exists())

    def test_recover_ignores_completed_and_failed_jobs(self):
        for index, status in enumerate(("completed", "failed")):
            job_dir = self.queue.root / f"20260614-22395{index}-deadbeef"
            job_dir.mkdir(parents=True)
            TranscodeJob(
                job_dir=job_dir,
                status=status,
                source_name="live.mp4",
                title="t",
                recorded_at=datetime(2026, 6, 14, 22, 39, 55).isoformat(),
                output_path=str(self.tmpdir / "output" / "live.mkv"),
            ).save()

        with mock.patch.object(TranscodeQueue, "enqueue_path") as enqueue_path:
            self.queue.recover()
        enqueue_path.assert_not_called()
        self.assertEqual(0, self.queue.job_queue.qsize())

    def test_disabled_transcode_keeps_direct_output(self):
        config = {k: v for k, v in self.config.items() if k != "transcode_enabled"}
        recorder = LiveRecoder(
            config, {"platform": "Bilibili", "id": "1207185", "name": "qianqian"}
        )
        source = self.make_source()
        output_path = recorder.finalize_recorded_file(
            source, source.name, "live title", datetime(2026, 6, 14, 22, 39, 55)
        )
        self.assertEqual(self.tmpdir / "output" / "live.mp4", output_path)
        self.assertTrue(output_path.exists())
        self.assertTrue(output_path.with_suffix(".nfo").exists())
        self.assertFalse(source.exists())
        self.assertFalse(self.queue.root.exists())

    def test_shutdown_terminates_running_ffmpeg_and_job_stays_running(self):
        job_dir = self.queue.root / "20260614-223955-sleep001"
        job_dir.mkdir(parents=True)
        TranscodeJob(
            job_dir=job_dir,
            status="pending",
            source_name="live.mp4",
            title="t",
            recorded_at=datetime(2026, 6, 14, 22, 39, 55).isoformat(),
            output_path=str(self.tmpdir / "output" / "live.mkv"),
        ).save()
        (job_dir / "source.mp4").write_bytes(b"source")

        def slow_cmd(source_path, part_path, target_kbps, audio_kbps):
            return ["sleep", "30"]

        with (
            mock.patch.object(TranscodeQueue, "build_ffmpeg_cmd", side_effect=slow_cmd),
            mock.patch.object(TranscodeQueue, "probe_source_kbps", return_value=6000),
            mock.patch.object(TranscodeQueue, "probe_audio_kbps", return_value=321),
        ):
            self.queue.enqueue_path(job_dir)
            deadline = time.time() + 5
            while time.time() < deadline and (
                TranscodeJob.load(job_dir).status == "pending"
            ):
                time.sleep(0.05)
            self.assertEqual("running", TranscodeJob.load(job_dir).status)
            started = time.time()
            self.queue.shutdown()
            self.assertLess(time.time() - started, 10)

        self.assertEqual("running", TranscodeJob.load(job_dir).status)

    def test_write_job_nfo_failure_does_not_fail_job(self):
        with (
            self.success_mocks(),
            mock.patch.object(
                TranscodeQueue,
                "write_job_nfo",
                side_effect=ValueError("bad nfo"),
            ),
        ):
            self.enqueue_source()
            self.queue.job_queue.join()
        job = self.load_job()
        self.assertEqual("completed", job.status)
        self.assertTrue(job.source_path.exists())


if __name__ == "__main__":
    unittest.main()
