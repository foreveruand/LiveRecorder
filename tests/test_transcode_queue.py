import asyncio
import shutil
import subprocess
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


def fake_ffmpeg_success(cmd, log_path, append=False):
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
        TranscodeQueue.shutdown_all()
        TranscodeQueue._registry.clear()
        shutil.rmtree(self.tmpdir, ignore_errors=True)
        logger.enable("live_recorder")

    @contextmanager
    def success_mocks(self, hw_decode=True):
        with (
            mock.patch.object(
                TranscodeQueue, "run_ffmpeg", side_effect=fake_ffmpeg_success
            ),
            mock.patch.object(TranscodeQueue, "probe_source_kbps", return_value=6000),
            mock.patch.object(TranscodeQueue, "probe_audio_kbps", return_value=321),
            mock.patch.object(
                TranscodeQueue, "is_qsv_decode_available", return_value=hw_decode
            ),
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
        job_dirs = self.queue_job_dirs()
        self.assertEqual(1, len(job_dirs))
        return TranscodeJob.load(job_dirs[0])

    def queue_job_dirs(self):
        if not self.queue.root.exists():
            return []
        return [d for d in self.queue.root.iterdir() if d.is_dir()]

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
            "h264_qsv",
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
        # 显存帧模式（-hwaccel qsv）中途变分辨率会无法重建滤镜链，刻意不用
        self.assertNotIn("-hwaccel", cmd)
        self.assertNotIn("qsvvpp", " ".join(cmd))

    def test_build_ffmpeg_cmd_soft_decode_fallback(self):
        cmd = self.queue.build_ffmpeg_cmd(
            Path("source.mp4"), Path("output.mkv.part"), 1300, 321, hw_decode=False
        )
        self.assertIn("h264", cmd)
        self.assertNotIn("h264_qsv", cmd)
        self.assertNotIn("-hwaccel", cmd)

    def test_build_standalone_hevc_cmd_supports_hevc_input_and_resets_timeline(
        self,
    ):
        cmd = self.queue.build_standalone_hevc_cmd(
            Path("part-0001.flv"),
            Path("standalone.mkv"),
            3000,
            192,
            video_codec="hevc",
            has_audio=True,
            hw_decode=True,
            encoder="hevc_qsv",
        )
        # 输入可能是 HEVC，不能沿用只解 H.264 的硬解路径
        self.assertIn("hevc_qsv", cmd)
        self.assertLess(cmd.index("hevc_qsv"), cmd.index("-i"))
        self.assertIn("setpts=PTS-STARTPTS", cmd[cmd.index("-vf") + 1])
        self.assertIn("asetpts=PTS-STARTPTS", cmd[cmd.index("-af") + 1])
        self.assertIn("aac", cmd)
        self.assertIn("3000k", cmd)
        self.assertEqual(cmd[cmd.index("-f") + 1], "matroska")
        self.assertEqual(cmd[-1], "standalone.mkv")

    def test_build_standalone_hevc_cmd_software_encoder_without_audio(self):
        cmd = self.queue.build_standalone_hevc_cmd(
            Path("part-0002.flv"),
            Path("standalone.mkv"),
            3000,
            192,
            video_codec="h264",
            has_audio=False,
            hw_decode=False,
            encoder="libx265",
        )
        self.assertIn("libx265", cmd)
        self.assertNotIn("h264_qsv", cmd)
        self.assertNotIn("-low_power", cmd)
        self.assertIn("-an", cmd)
        self.assertNotIn("-af", cmd)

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

    def test_probe_source_kbps_ignores_implausible_bitrate(self):
        source = self.make_source()
        with source.open("wb") as f:
            f.truncate(5_000_000)
        # 容器时长被拼接点撑大时 ffprobe 算出的码率会低到荒谬值（如 1750bps）
        with mock.patch(
            "live_recorder.subprocess.run",
            return_value=mock.Mock(
                returncode=0,
                stdout=(
                    '{"streams": [{"codec_type": "video", "bit_rate": "1750",'
                    ' "nb_frames": "600", "r_frame_rate": "60/1"}],'
                    ' "format": {"bit_rate": "1750"}}'
                ),
            ),
        ):
            self.assertEqual(4000, self.queue.probe_source_kbps(source))

    def test_probe_source_kbps_falls_back_to_default_without_frames(self):
        with mock.patch(
            "live_recorder.subprocess.run",
            return_value=mock.Mock(
                returncode=0,
                stdout='{"streams": [{"codec_type": "video", "bit_rate": "1750"}]}',
            ),
        ):
            self.assertEqual(
                TranscodeQueue.DEFAULT_TARGET_KBPS,
                self.queue.probe_source_kbps(Path("missing.mp4")),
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
        self.assertFalse((self.tmpdir / "user_temp" / ".transcode_queue").exists())
        self.assertTrue((self.tmpdir / "output" / "user.mkv").exists())
        self.assertEqual([], self.queue_job_dirs())

    def test_worker_completes_job_and_publishes_mkv(self):
        with self.success_mocks():
            self.enqueue_source()
            self.queue.job_queue.join()
        final_path = self.tmpdir / "output" / "live.mkv"
        self.assertTrue(final_path.exists())
        self.assertEqual("live.mkv", final_path.name)
        self.assertTrue(final_path.with_suffix(".nfo").exists())
        # delete_source=False：源文件移到输出目录保留备份，任务目录整体清理
        self.assertTrue((self.tmpdir / "output" / "live.mp4").exists())
        self.assertEqual([], self.queue_job_dirs())

    def test_failed_job_when_ffmpeg_fails(self):
        with (
            mock.patch.object(TranscodeQueue, "run_ffmpeg", return_value=1),
            mock.patch.object(TranscodeQueue, "probe_source_kbps", return_value=6000),
            mock.patch.object(TranscodeQueue, "probe_audio_kbps", return_value=321),
            mock.patch.object(
                TranscodeQueue, "is_qsv_decode_available", return_value=True
            ),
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
            mock.patch.object(TranscodeQueue, "probe_audio_kbps", return_value=321),
            mock.patch.object(
                TranscodeQueue, "is_qsv_decode_available", return_value=False
            ),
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

    def test_delete_source_requires_decodable_output(self):
        assert self.queue is not None
        self.queue.config["transcode_delete_source"] = True
        with self.success_mocks(), mock.patch.object(self.queue, "validate_concat_output", return_value=None):
            self.enqueue_source()
            self.queue.job_queue.join()
        jobs = self.queue_job_dirs()
        self.assertEqual(len(jobs), 1)
        self.assertTrue((jobs[0] / "source.mp4").exists())

    def test_delete_source_true_removes_source_after_success(self):
        self.queue.config["transcode_delete_source"] = True
        with self.success_mocks(), mock.patch.object(self.queue, "validate_concat_output", return_value=True):
            self.enqueue_source()
            self.queue.job_queue.join()
        final_path = self.tmpdir / "output" / "live.mkv"
        self.assertTrue(final_path.exists())
        self.assertEqual([], list(final_path.parent.glob("*.mp4")))
        self.assertEqual([], self.queue_job_dirs())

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
        self.assertFalse(job_dir.exists())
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

        def slow_cmd(source_path, part_path, target_kbps, audio_kbps, hw_decode=True):
            return ["sleep", "30"]

        with (
            mock.patch.object(TranscodeQueue, "build_ffmpeg_cmd", side_effect=slow_cmd),
            mock.patch.object(TranscodeQueue, "probe_source_kbps", return_value=6000),
            mock.patch.object(TranscodeQueue, "probe_audio_kbps", return_value=321),
            mock.patch.object(
                TranscodeQueue, "is_qsv_decode_available", return_value=True
            ),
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
        final_path = self.tmpdir / "output" / "live.mkv"
        self.assertTrue(final_path.exists())
        self.assertTrue((self.tmpdir / "output" / "live.mp4").exists())
        self.assertEqual([], self.queue_job_dirs())

    def test_probe_qsv_decode_success(self):
        with mock.patch(
            "live_recorder.subprocess.run",
            return_value=mock.Mock(returncode=0),
        ):
            self.assertTrue(self.queue.is_qsv_decode_available())
            # 第二次走缓存，不应再调用 ffmpeg
            with mock.patch(
                "live_recorder.subprocess.run",
                side_effect=AssertionError("should be cached"),
            ):
                self.assertTrue(self.queue.is_qsv_decode_available())

    def test_probe_qsv_decode_failure_falls_back(self):
        with mock.patch(
            "live_recorder.subprocess.run",
            side_effect=subprocess.CalledProcessError(1, "ffmpeg"),
        ):
            queue = TranscodeQueue.get(
                {**self.config, "tempfolder": str(self.tmpdir / "temp2")}
            )
            self.assertFalse(queue.is_qsv_decode_available())

    def test_process_job_prefers_hw_decode_and_falls_back_to_soft(self):
        calls = []

        def failing_hw_then_success(cmd, log_path, append=False):
            calls.append((list(cmd), append))
            if len(calls) == 1:
                self.assertIn("h264_qsv", cmd)
                return 1
            self.assertIn("h264", cmd)
            self.assertNotIn("h264_qsv", cmd)
            self.assertTrue(append)
            Path(cmd[-1]).write_bytes(b"mkvdata")
            return 0

        with (
            mock.patch.object(
                TranscodeQueue, "run_ffmpeg", side_effect=failing_hw_then_success
            ),
            mock.patch.object(TranscodeQueue, "probe_source_kbps", return_value=6000),
            mock.patch.object(TranscodeQueue, "probe_audio_kbps", return_value=321),
            mock.patch.object(
                TranscodeQueue, "is_qsv_decode_available", return_value=True
            ),
            mock.patch(
                "live_recorder.subprocess.run",
                return_value=mock.Mock(returncode=0, stdout=FFPROBE_HEVC_JSON),
            ),
        ):
            self.enqueue_source()
            self.queue.job_queue.join()
        self.assertEqual(2, len(calls))
        self.assertTrue((self.tmpdir / "output" / "live.mkv").exists())
        self.assertEqual([], self.queue_job_dirs())

    def test_process_job_uses_soft_decode_when_probe_fails(self):
        seen = []

        def record_cmd(cmd, log_path, append=False):
            seen.append(list(cmd))
            Path(cmd[-1]).write_bytes(b"mkvdata")
            return 0

        with (
            mock.patch.object(TranscodeQueue, "run_ffmpeg", side_effect=record_cmd),
            mock.patch.object(TranscodeQueue, "probe_source_kbps", return_value=6000),
            mock.patch.object(TranscodeQueue, "probe_audio_kbps", return_value=321),
            mock.patch.object(
                TranscodeQueue, "is_qsv_decode_available", return_value=False
            ),
            mock.patch(
                "live_recorder.subprocess.run",
                return_value=mock.Mock(returncode=0, stdout=FFPROBE_HEVC_JSON),
            ),
        ):
            self.enqueue_source()
            self.queue.job_queue.join()
        self.assertEqual(1, len(seen))
        self.assertIn("h264", seen[0])
        self.assertNotIn("h264_qsv", seen[0])

    def test_transcode_job_parts_fields_roundtrip(self):
        job_dir = self.tmpdir / "job_parts"
        job_dir.mkdir(parents=True)
        job = TranscodeJob(
            job_dir=job_dir,
            job_type="parts",
            parts_paths=["/tmp/p1.flv", "/tmp/p2.flv"],
            parts_dir="/tmp/parts",
            trans_dir="/tmp/trans",
            title="live",
            source_name="live.flv",
        )
        job.save()
        loaded = TranscodeJob.load(job_dir)
        self.assertEqual("parts", loaded.job_type)
        self.assertEqual(["/tmp/p1.flv", "/tmp/p2.flv"], loaded.parts_paths)
        self.assertEqual("/tmp/parts", loaded.parts_dir)
        self.assertEqual("/tmp/trans", loaded.trans_dir)

    def test_recover_parts_job_resets_running_and_cleans_tmp_files(self):
        job_dir = self.queue.root / "20261029-000000-deadbeef"
        job_dir.mkdir(parents=True, exist_ok=True)
        trans_dir = self.tmpdir / "temp" / "orphan.trans"
        trans_dir.mkdir(parents=True, exist_ok=True)
        tmp_file = trans_dir / "part-0001.mkv.tmp"
        tmp_file.write_bytes(b"temp-data")
        merged_file = trans_dir / "merged.12345678.mkv"
        merged_file.write_bytes(b"merged-temp")
        valid_mkv = trans_dir / "part-0001.mkv"
        valid_mkv.write_bytes(b"valid-data")

        job = TranscodeJob(
            job_dir=job_dir,
            job_type="parts",
            status="running",
            source_name="live.flv",
            parts_paths=["/tmp/p1.flv"],
            parts_dir=str(self.tmpdir / "temp" / "orphan.parts"),
            trans_dir=str(trans_dir),
        )
        job.save()

        # 启动 recover 前不要让后台 worker 处理任务
        with mock.patch.object(self.queue, "start_worker"):
            self.queue.recover()

        reloaded = TranscodeJob.load(job_dir)
        self.assertEqual("pending", reloaded.status)
        # .tmp 与中间拼接临时文件被清理
        self.assertFalse(tmp_file.exists())
        self.assertFalse(merged_file.exists())
        # 已完成的 valid_mkv 保留
        self.assertTrue(valid_mkv.exists())
        self.assertEqual(1, self.queue.job_queue.qsize())

    def test_process_job_dispatches_parts_job(self):
        job_dir = self.queue.root / "20261029-000000-cafebabe"
        job_dir.mkdir(parents=True, exist_ok=True)
        job = TranscodeJob(
            job_dir=job_dir,
            job_type="parts",
            status="pending",
            source_name="live.flv",
        )
        job.save()

        with mock.patch.object(self.queue, "process_parts_job") as mock_parts_job:
            self.queue.process_job(job_dir)
            mock_parts_job.assert_called_once()
            called_job = mock_parts_job.call_args[0][0]
            self.assertEqual("parts", called_job.job_type)


if __name__ == "__main__":
    unittest.main()
