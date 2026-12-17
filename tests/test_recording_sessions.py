import asyncio
import shutil
import subprocess
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

from loguru import logger

from live_recorder import Douyu, LiveRecoder, TranscodeJob, TranscodeQueue, recording_sessions

FFPROBE_HEVC_JSON = (
    '{"streams": [{"codec_type": "video", "codec_name": "hevc", "width": 1920, "height": 1080, "avg_frame_rate": "30/1", "pix_fmt": "yuv420p"}],'
    ' "format": {"format_name": "matroska,webm", "duration": "300"}}'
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
        TranscodeQueue.shutdown_all()
        TranscodeQueue._registry.clear()
        shutil.rmtree(self.tmpdir, ignore_errors=True)
        logger.enable("live_recorder")

    def write_part(self, path: Path, size_mb: int = 11):
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("wb") as f:
            f.truncate(size_mb * 1024 * 1024)

    def fake_media_run(self, captured=None, concat_error=None):
        """模拟 ffprobe/ffmpeg：ffprobe 返回 HEVC，ffmpeg 写出目标文件。"""

        def fake_run(cmd, *args, **kwargs):
            if cmd[-1] == "-":
                return mock.Mock(returncode=0, stdout="", stderr="")
            if Path(str(cmd[0])).name == "ffprobe":
                if "frame=pts" in cmd:
                    return mock.Mock(returncode=0, stdout="1\n" * 30)
                data = FFPROBE_HEVC_JSON
                if not Path(cmd[-1]).name.startswith("part-"):
                    data = data.replace('"300"', '"600"')
                return mock.Mock(returncode=0, stdout=data, stderr="")
            if captured is not None:
                captured.append(list(cmd))
            if "concat" in cmd:
                if concat_error is not None:
                    raise concat_error
                Path(cmd[-1]).write_bytes(b"final")
                return mock.Mock(returncode=0, stdout="", stderr="")
            Path(cmd[-1]).write_bytes(b"media")
            return mock.Mock(returncode=0, stdout="", stderr="")

        return fake_run

    def test_small_nonempty_survives(self):
        path = self.tmpdir / "short.flv"
        path.write_bytes(b"data")
        self.assertFalse(self.recorder.delete_incomplete_recording(path))
        self.assertTrue(path.exists())

    def test_unknown_or_partial_is_not_valid(self):
        with mock.patch.object(self.recorder, "probe_concat_meta", side_effect=ValueError):
            self.assertFalse(self.recorder.validate_concat_output(Path("unknown")))
        with mock.patch.object(self.recorder, "probe_concat_meta", return_value={"duration": 60, "video": True, "audio": False}), mock.patch.object(self.recorder, "count_decoded_frames", side_effect=[30, 0, 30]):
            self.assertFalse(self.recorder.validate_concat_output(Path("partial")))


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

        with mock.patch(
            "live_recorder.subprocess.run", side_effect=self.fake_media_run()
        ):
            self.recorder.finish_recording_session(url)

        output_path = self.tmpdir / "output" / session.filename
        self.assertTrue(output_path.exists())
        self.assertFalse(session.parts_dir.exists())
        self.assertNotIn(self.recorder.get_recording_key(url), recording_sessions)

    @mock.patch.object(TranscodeQueue, "enqueue_path", lambda *args: None)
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

        with mock.patch(
            "live_recorder.subprocess.run",
            side_effect=self.fake_media_run(concat_error=RuntimeError("ffmpeg failed")),
        ):
            self.recorder.finish_recording_session(url)

        self.assertTrue(part1.exists())
        self.assertTrue(part2.exists())
        self.assertTrue(session.parts_dir.exists())
        self.assertNotIn(self.recorder.get_recording_key(url), recording_sessions)

    def test_disabled_period_finishes_pending_session_before_sleep(self):
        url = "https://live.bilibili.com/1207185"
        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        part1 = session.next_part_path()
        self.write_part(part1)
        session.parts.append(part1)

        self.recorder.disable_hours = "00:00-23:59"

        with (
            mock.patch.object(self.recorder, "probe_part_duration", return_value=600.0),
            mock.patch(
                "live_recorder.subprocess.run",
                side_effect=self.fake_media_run(),
            ),
            mock.patch("asyncio.sleep", side_effect=asyncio.CancelledError),
        ):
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

        with mock.patch(
            "live_recorder.subprocess.run", side_effect=self.fake_media_run()
        ):
            self.recorder.recover_orphan_recording_sessions()

        output_path = self.tmpdir / "output" / f"{stem}.mp4"
        self.assertTrue(output_path.exists())
        self.assertFalse(parts_dir.exists())
        self.assertEqual({}, recording_sessions)

    @mock.patch.object(TranscodeQueue, "enqueue_path", lambda *args: None)
    def test_recover_orphan_keeps_parts_and_clears_session_when_ffmpeg_fails(self):
        stem = "[2026.06.14 22.39.55][Bilibili][qianqian]live title"
        parts_dir = self.tmpdir / "temp" / f"{stem}.parts"
        part1 = parts_dir / "part-0001.flv"
        self.write_part(part1)

        with mock.patch(
            "live_recorder.subprocess.run",
            side_effect=RuntimeError("ffmpeg failed"),
        ):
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

        with mock.patch("live_recorder.subprocess.run") as subprocess_run:
            self.recorder.recover_orphan_recording_sessions()

        subprocess_run.assert_not_called()
        self.assertTrue(part1.exists())
        self.assertTrue(parts_dir.exists())
        self.assertEqual({}, recording_sessions)

    def test_validate_concat_output_accepts_decodable_samples(self):
        merged = self.tmpdir / "temp" / "merged.mp4"
        with (
            mock.patch.object(
                self.recorder,
                "probe_concat_meta",
                return_value={"duration": 3600, "video": True, "audio": True},
            ),
            mock.patch.object(self.recorder, "count_decoded_frames", return_value=60),
        ):
            self.assertTrue(self.recorder.validate_concat_output(merged))

    def test_validate_concat_output_skips_stream_not_present(self):
        merged = self.tmpdir / "temp" / "merged.mp4"
        with (
            mock.patch.object(
                self.recorder,
                "probe_concat_meta",
                return_value={"duration": 3600, "video": True, "audio": False},
            ),
            mock.patch.object(
                self.recorder, "count_decoded_frames", return_value=60
            ) as count_frames,
        ):
            self.assertTrue(self.recorder.validate_concat_output(merged))
        self.assertEqual(count_frames.call_count, 3)

    def test_validate_concat_output_rejects_when_no_sample_decodes(self):
        merged = self.tmpdir / "temp" / "merged.mp4"
        with (
            mock.patch.object(
                self.recorder,
                "probe_concat_meta",
                return_value={"duration": 3600, "video": True, "audio": True},
            ),
            mock.patch.object(self.recorder, "count_decoded_frames", return_value=0),
        ):
            self.assertFalse(self.recorder.validate_concat_output(merged))

    @mock.patch.object(TranscodeQueue, "enqueue_path", lambda *args: None)
    def test_finish_session_quarantines_damaged_concat_output(self):
        url = "https://live.bilibili.com/1207185"
        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        part1 = session.next_part_path()
        part2 = session.next_part_path()
        self.write_part(part1)
        self.write_part(part2)
        session.parts.extend([part1, part2])

        with (
            mock.patch(
                "live_recorder.subprocess.run",
                side_effect=self.fake_media_run(),
            ),
            mock.patch.object(
                self.recorder,
                "probe_concat_meta",
                return_value={"duration": 3600, "video": True, "audio": True},
            ),
            mock.patch.object(self.recorder, "count_decoded_frames", return_value=0),
        ):
            self.recorder.finish_recording_session(url)

        self.assertTrue((self.tmpdir / "temp" / "damaged" / session.filename).exists())
        self.assertFalse((self.tmpdir / "output" / session.filename).exists())
        # 合并校验失败只隔离坏合并结果，原始分段必须保留供排查/恢复
        self.assertTrue(session.parts_dir.exists())
        self.assertTrue(part1.exists())
        self.assertTrue(part2.exists())
        self.assertNotIn(self.recorder.get_recording_key(url), recording_sessions)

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
            mock.patch("live_recorder.subprocess.run", side_effect=self.fake_media_run()),
            mock.patch.object(
                TranscodeQueue, "run_ffmpeg", side_effect=fake_run
            ) as run_ffmpeg,
            mock.patch.object(
                TranscodeQueue, "probe_source_kbps", return_value=6000
            ),
        ):
            recorder.finish_recording_session(url)
            queue.job_queue.join()

        run_ffmpeg.assert_called_once()
        output_path = self.tmpdir / "output" / session.filename
        # delete_source=False：源 MP4 作为备份移到输出目录，转码产物为同名 .mkv
        self.assertTrue(output_path.exists())
        mkv_path = output_path.with_suffix(".mkv")
        self.assertTrue(mkv_path.exists())
        self.assertTrue(mkv_path.with_suffix(".nfo").exists())
        self.assertFalse(session.parts_dir.exists())
        self.assertNotIn(recorder.get_recording_key(url), recording_sessions)
        self.assertEqual(
            [],
            [d for d in queue.root.iterdir() if d.is_dir()]
            if queue.root.exists()
            else [],
        )

    def test_build_concat_cmd_maps_streams_explicitly(self):
        concat_list = self.tmpdir / "temp" / "concat.txt"
        output = self.tmpdir / "temp" / "out.mp4"
        cmd = self.recorder.build_concat_cmd(concat_list, output, "mp4")
        maps = [cmd[i + 1] for i, arg in enumerate(cmd[:-1]) if arg == "-map"]
        self.assertEqual(maps, ["0:v:0", "0:a?"])
        # 输入期 flag 必须位于 -i 之前，-map 必须位于输出文件之前
        self.assertLess(cmd.index("+genpts"), cmd.index("-i"))
        self.assertLess(cmd.index("0:a?"), len(cmd) - 1)
        self.assertEqual(cmd[-1], str(output))
        self.assertIn("faststart", cmd)

    def test_build_concat_cmd_skips_faststart_for_non_mp4(self):
        cmd = self.recorder.build_concat_cmd(
            Path("concat.txt"), Path("out.mkv"), "mkv"
        )
        self.assertNotIn("faststart", cmd)
        self.assertEqual(cmd[-1], str(Path("out.mkv")))

    @staticmethod
    def _meta(duration, container_duration=None, video=None, audio=None):
        return {
            "duration": duration,
            "container_duration": (
                duration if container_duration is None else container_duration
            ),
            "video": video or ("h264", 1920, 1080, "30/1", "yuv420p"),
            "audio": audio or ("aac", "44100", 2),
            "video_bit_rate": 4_000_000,
            "audio_bit_rate": 128_000,
            "has_video": True,
            "has_audio": True,
        }

    def _run_concat_with_meta(self, session, url, meta_for):
        captured = {}

        def params_for(path):
            # 归一化产物叫 part-0001.norm.mkv，映射回原分片取参数
            return meta_for(Path(str(path).replace(".norm.mkv", ".flv")))

        def fake_run(cmd, *args, **kwargs):
            if "concat" in cmd:
                list_path = Path(cmd[cmd.index("-i") + 1])
                captured["concat_txt"] = list_path.read_text(encoding="utf-8")
                captured["concat_cmd"] = cmd
            Path(cmd[-1]).write_bytes(b"final")
            return mock.Mock(returncode=0, stdout="", stderr="")

        with (
            mock.patch.object(
                self.recorder, "probe_part_meta", side_effect=meta_for
            ),
            mock.patch.object(self.recorder, "validate_concat_output", return_value=True),
            mock.patch("live_recorder.subprocess.run", side_effect=fake_run),
        ):
            self.recorder.finish_recording_session(url)
        return captured

    def test_concat_keeps_part_with_inflated_container_duration(self):
        # 直播分片带绝对时间戳时 container 时长被撑大，但 probe_part_meta 已用
        # 真实时长兜底，正常分片必须保留（回归：曾把整晚录制删到只剩十几分钟）。
        url = "https://live.bilibili.com/1207185"
        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        part1 = session.next_part_path()
        part2 = session.next_part_path()
        self.write_part(part1)
        self.write_part(part2)
        session.parts.extend([part1, part2])

        def meta_for(path):
            if path == part2:
                return self._meta(300.0, container_duration=30000.0)
            return self._meta(300.0, container_duration=5052.0)

        captured = self._run_concat_with_meta(session, url, meta_for)
        self.assertIn("part-0001.norm.mkv", captured["concat_txt"])
        self.assertIn("part-0002.norm.mkv", captured["concat_txt"])
        # 参数一致时必须继续走 -c copy，不能无谓重编码
        self.assertIn("-c", captured["concat_cmd"])
        self.assertEqual(captured["concat_cmd"][captured["concat_cmd"].index("-c") + 1], "copy")
        self.assertNotIn("libx264", captured["concat_cmd"])
        # 参数一致时不额外生成独立 HEVC 分段
        self.assertEqual(
            [],
            list(
                (self.tmpdir / "temp").glob(
                    f"{Path(session.filename).stem}.part-*.mkv"
                )
            ),
        )

    def test_implausible_duration_isolated_not_deleted(self):
        queue, _, parts = self.make_parts_job(2)
        meta = {parts[0]: self._meta(300), parts[1]: self._meta(30000)}
        self.assertEqual(queue.compatible_groups(parts, meta), [[parts[0]], [parts[1]]])
        self.assertTrue(all(p.exists() for p in parts))
    def test_probe_part_duration_uses_pts_span(self):
        part = self.tmpdir / "x.flv"
        with mock.patch(
            "live_recorder.subprocess.run",
            return_value=mock.Mock(
                stdout="5052.0\n5080.5\n5100.0\n", stderr=""
            ),
        ):
            duration = self.recorder.probe_part_duration(part)
        self.assertAlmostEqual(duration, 48.0, places=3)

    @mock.patch.object(TranscodeQueue, "enqueue_path", lambda *args: None)
    def test_concat_mismatch_enqueues_parts_and_returns_immediately(self):
        url = "https://live.bilibili.com/1207185"
        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        parts = [session.next_part_path() for _ in range(3)]
        for part in parts:
            self.write_part(part)
        session.parts.extend(parts)

        def meta_for(path):
            if path == parts[1]:
                return self._meta(
                    300.0,
                    video=("hevc", 1920, 1080, "60/1", "yuv420p"),
                )
            return self._meta(
                300.0, video=("h264", 1280, 720, "30/1", "yuv420p")
            )

        captured = []
        with (
            mock.patch.object(
                self.recorder, "probe_part_meta", side_effect=meta_for
            ),
            mock.patch(
                "live_recorder.subprocess.run",
                side_effect=self.fake_media_run(captured),
            ),
        ):
            self.recorder.finish_recording_session(url)

        # finish_recording_session 立即返回，不进行同步转码或拼接
        concat_cmds = [cmd for cmd in captured if "concat" in cmd]
        self.assertEqual([], concat_cmds)
        reencode_cmds = [
            cmd for cmd in captured if "libx264" in cmd or "hevc_qsv" in cmd
        ]
        self.assertEqual([], reencode_cmds)

        # 任务已加入转码队列
        queue = self.recorder.get_transcode_helper()
        job_dirs = [d for d in queue.root.iterdir() if d.is_dir()]
        self.assertEqual(1, len(job_dirs))
        job = TranscodeJob.load(job_dirs[0])
        self.assertEqual("parts", job.job_type)
        self.assertEqual([str(p) for p in parts], job.parts_paths)
        self.assertEqual(str(session.parts_dir), job.parts_dir)
        stem = Path(session.filename).stem
        self.assertEqual(str(self.tmpdir / "temp" / f"{stem}.trans"), job.trans_dir)
        self.assertEqual(str(self.tmpdir / "output" / f"{stem}.mkv"), job.output_path)

        # 录制会话已移除，但原始 .parts 目录必须保留供队列转码
        self.assertNotIn(self.recorder.get_recording_key(url), recording_sessions)
        self.assertTrue(session.parts_dir.exists())

    def make_parts_job(self, count, encode=False):
        session = self.recorder.start_or_get_recording_session(
            "url", "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        parts = [session.next_part_path() for _ in range(count)]
        for p in parts:
            self.write_part(p)
        self.recorder.config["transcode_enabled"] = encode
        queue = self.recorder.get_transcode_helper()
        return queue, queue.create_parts_job(self.recorder, session, parts), parts

    def test_groups_preserve_order_and_unknown_boundaries(self):
        queue, job, parts = self.make_parts_job(7)
        meta = dict.fromkeys(parts, self._meta(300))
        meta[parts[2]] = self._meta(300, video=("hevc", 1280, 720, "30/1", "yuv420p"))
        meta[parts[5]] = {}
        self.assertEqual(queue.compatible_groups(parts, meta),
                         [parts[:2], parts[2:3], parts[3:5], parts[5:6], parts[6:]])

    def test_copy_failure_publishes_independent_parts(self):
        queue, job, parts = self.make_parts_job(2)
        with (mock.patch.object(queue, "probe_part_meta", return_value=self._meta(300)),
              mock.patch.object(queue, "validate_concat_output", return_value=True),
              mock.patch("live_recorder.subprocess.run", side_effect=self.fake_media_run(concat_error=ValueError())),
              mock.patch.object(queue, "transcode_part_to_standalone_hevc") as encode):
            queue.process_parts_job(job)
        encode.assert_not_called()
        self.assertEqual(job.status, "completed")
        self.assertFalse(Path(job.parts_dir).exists())
        self.assertEqual(len(list(self.recorder.output_dir.glob("* - Part *.mp4"))), 2)

    def test_failed_middle_transcode_does_not_block_next(self):
        queue, job, parts = self.make_parts_job(3, encode=True)
        job.split_only = True
        job.delete_source = True

        def transcode(source, target, *args, **kwargs):
            if source == parts[1]:
                raise RuntimeError("bad part")
            target.write_bytes(b"encoded")

        with (mock.patch.object(queue, "probe_part_meta", return_value=self._meta(300)),
              mock.patch.object(queue, "validate_concat_output", return_value=True),
              mock.patch.object(queue, "transcode_part_to_standalone_hevc", side_effect=transcode)):
            queue.process_parts_job(job)
        self.assertEqual(job.status, "failed")
        self.assertEqual([p.exists() for p in parts], [False, True, False])
        self.assertTrue(list(self.recorder.output_dir.glob("* - Part 03.mkv")))

    def test_virtual_parts_never_concat(self):
        queue = self.recorder.get_transcode_helper()
        folder = self.tmpdir / "legacy.trans"
        self.write_part(folder / "part-0001.mkv")
        self.write_part(folder / "part-0002.mkv")
        job = queue.create_virtual_parts_job(self.recorder, folder, "legacy")
        with (mock.patch.object(queue, "probe_part_meta", return_value=self._meta(300)),
              mock.patch.object(queue, "validate_concat_output", side_effect=[False, True]),
              mock.patch.object(queue, "copy_group") as concat):
            queue.process_parts_job(job)
        concat.assert_not_called()
        self.assertTrue((folder / "part-0001.mkv").exists())
        self.assertTrue((self.recorder.output_dir / "legacy - Part 02.mkv").exists())

    def test_standalone_bitrates_prefers_measured_over_nominal_metadata(self):
        # 直播 FLV 的 stream bit_rate 是推流方写的名义值（1080p 常年写 4096k），
        # 实测只有 307k 时不能按名义值算目标码率，否则"压缩"会变成膨胀。
        part = self.tmpdir / "part-0001.flv"
        self.write_part(part, size_mb=11)
        helper = TranscodeQueue(
            self.tmpdir / "temp", {"transcode_bitrate_percent": 65}
        )
        meta = self._meta(
            300.0, video=("h264", 1920, 1080, "60/1", "yuv420p")
        )

        target_kbps, audio_kbps = helper.standalone_bitrates(part, meta)

        self.assertEqual(128, audio_kbps)
        # 11MB / 300s ≈ 307kbps，减去 128k 音频后按 65% 取整
        self.assertEqual((307 - 128) * 65 // 100, target_kbps)
        self.assertLess(target_kbps, 4_000 * 65 // 100)

    def test_standalone_bitrates_falls_back_to_declared_without_duration(self):
        part = self.tmpdir / "part-0001.flv"
        self.write_part(part)
        helper = TranscodeQueue(
            self.tmpdir / "temp", {"transcode_bitrate_percent": 65}
        )
        meta = self._meta(0)

        target_kbps, _ = helper.standalone_bitrates(part, meta)

        self.assertEqual(4_000 * 65 // 100, target_kbps)

    def test_stream_params_match_detects_pix_fmt_and_frame_rate_difference(self):
        base = self._meta(
            300.0, video=("hevc", 1920, 1080, "30/1", "yuv420p")
        )
        same = self._meta(
            300.0, video=("hevc", 1920, 1080, "30.000", "yuv420p")
        )
        different_pix_fmt = self._meta(
            300.0, video=("hevc", 1920, 1080, "30/1", "yuv420p10le")
        )
        different_fps = self._meta(
            300.0, video=("hevc", 1920, 1080, "60/1", "yuv420p")
        )

        self.assertTrue(self.recorder.stream_params_match(base, same))
        self.assertFalse(
            self.recorder.stream_params_match(base, different_pix_fmt)
        )
        self.assertFalse(
            self.recorder.stream_params_match(base, different_fps)
        )

    @mock.patch.object(TranscodeQueue, "enqueue_path", lambda *args: None)
    def test_recover_orphan_mismatch_enqueues_parts(self):
        stem = "[2026.06.14 22.39.55][Bilibili][qianqian]live title"
        parts_dir = self.tmpdir / "temp" / f"{stem}.parts"
        part1 = parts_dir / "part-0001.flv"
        part2 = parts_dir / "part-0002.flv"
        self.write_part(part1)
        self.write_part(part2)

        def meta_for(path):
            if path.name == "part-0002.flv":
                return self._meta(
                    300.0,
                    video=("hevc", 1920, 1080, "60/1", "yuv420p"),
                )
            return self._meta(
                300.0, video=("h264", 1280, 720, "30/1", "yuv420p")
            )

        with (
            mock.patch.object(
                self.recorder, "probe_part_meta", side_effect=meta_for
            ),
            mock.patch(
                "live_recorder.subprocess.run",
                side_effect=self.fake_media_run(),
            ),
        ):
            self.recorder.recover_orphan_recording_sessions()

        queue = self.recorder.get_transcode_helper()
        job_dirs = [d for d in queue.root.iterdir() if d.is_dir()]
        self.assertEqual(1, len(job_dirs))
        job = TranscodeJob.load(job_dirs[0])
        self.assertEqual("parts", job.job_type)
        self.assertEqual([str(part1), str(part2)], job.parts_paths)
        self.assertTrue(parts_dir.exists())

    @mock.patch.object(TranscodeQueue, "enqueue_path", lambda *args: None)
    def test_recover_orphan_trans_without_parts_enqueues_virtual_parts(self):
        stem = "[2026.06.14 22.39.55][Bilibili][qianqian]live title"
        trans_dir = self.tmpdir / "temp" / f"{stem}.trans"
        trans_dir.mkdir(parents=True, exist_ok=True)
        mkv1 = trans_dir / "part-0001.mkv"
        mkv2 = trans_dir / "part-0002.mkv"
        mkv1.write_bytes(b"mkv1")
        mkv2.write_bytes(b"mkv2")

        with mock.patch(
            "live_recorder.subprocess.run",
            side_effect=self.fake_media_run(),
        ):
            self.recorder.recover_orphan_recording_sessions()

        queue = self.recorder.get_transcode_helper()
        job_dirs = [d for d in queue.root.iterdir() if d.is_dir()]
        self.assertEqual(1, len(job_dirs))
        job = TranscodeJob.load(job_dirs[0])
        self.assertEqual("parts", job.job_type)
        self.assertEqual([], job.parts_paths)
        self.assertEqual(str(trans_dir), job.trans_dir)

    def test_run_record_preserves_uncertain_part(self):
        url = "https://live.bilibili.com/1207185"

        def fake_writer(stream, url_arg, record_path):
            self.write_part(record_path)
            return record_path

        with (
            mock.patch.object(
                self.recorder, "stream_writer", side_effect=fake_writer
            ),
            mock.patch.object(
                self.recorder,
                "probe_part_meta",
                return_value={
                    "duration": 300.0,
                    "video": ("h264", 1920, 1080, "30/1"),
                    "audio": ("aac", "44100", 2),
                    "has_video": True,
                    "has_audio": True,
                },
            ),
            mock.patch.object(
                self.recorder, "count_decoded_frames", return_value=0
            ),
        ):
            self.recorder.run_record(mock.Mock(), url, "title", "flv")

        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        self.assertEqual(len(session.parts), 1)
        self.assertTrue(session.parts[0].exists())

    def test_run_record_keeps_decodable_part(self):
        url = "https://live.bilibili.com/1207185"

        def fake_writer(stream, url_arg, record_path):
            self.write_part(record_path)
            return record_path

        with (
            mock.patch.object(
                self.recorder, "stream_writer", side_effect=fake_writer
            ),
            mock.patch.object(
                self.recorder,
                "probe_part_meta",
                return_value={
                    "duration": 300.0,
                    "video": ("h264", 1920, 1080, "30/1"),
                    "audio": ("aac", "44100", 2),
                    "has_video": True,
                    "has_audio": True,
                },
            ),
            mock.patch.object(
                self.recorder, "count_decoded_frames", return_value=60
            ),
        ):
            self.recorder.run_record(mock.Mock(), url, "title", "flv")

        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        self.assertEqual(len(session.parts), 1)
        cmd = self.recorder.build_concat_cmd(
            Path("concat.txt"), Path("out.mkv"), "mkv"
        )
        self.assertNotIn("faststart", cmd)
        self.assertEqual(cmd[-1], str(Path("out.mkv")))

    def test_normalize_concat_part_rebases_with_copy_remux(self):
        part = self.tmpdir / "temp" / "part-0001.flv"
        part.parent.mkdir(parents=True, exist_ok=True)
        part.write_bytes(b"fakeflv")
        captured = {}

        def fake_run(cmd, *args, **kwargs):
            captured["cmd"] = cmd
            captured["kwargs"] = kwargs
            Path(cmd[-1]).write_bytes(b"norm")
            return mock.Mock(returncode=0, stdout="", stderr="")

        with mock.patch("live_recorder.subprocess.run", side_effect=fake_run):
            norm = self.recorder.normalize_concat_part(part)

        # 输出必须是 matroska：FLV muxer 不支持 HEVC，写成 .flv 会让
        # HEVC 分片归一化必然失败，最终拼出坏文件（2026-10-26 事故）。
        self.assertEqual(norm.name, "part-0001.norm.mkv")
        # 斗鱼分片元数据含 GBK 标题，ffmpeg 原样打印到 stderr；
        # 必须容错解码，否则 UnicodeDecodeError 会让归一化静默失败。
        self.assertEqual(captured["kwargs"].get("errors"), "replace")
        cmd = captured["cmd"]
        self.assertIn("+genpts", cmd)
        self.assertEqual(cmd[cmd.index("-f") + 1], "matroska")
        maps = [cmd[i + 1] for i, arg in enumerate(cmd[:-1]) if arg == "-map"]
        self.assertEqual(maps, ["0:v:0", "0:a?"])
        self.assertLess(cmd.index("-i"), cmd.index("0:v:0"))
        self.assertEqual(cmd[-1], str(norm))

    def test_normalize_does_not_force_reencode(self):
        part = self.tmpdir / "temp" / "part-0003.flv"
        part.parent.mkdir(parents=True, exist_ok=True)
        part.write_bytes(b"fakehevc")
        calls = []

        def fake_run(cmd, *args, **kwargs):
            calls.append(cmd)
            if len(calls) == 1:
                raise subprocess.CalledProcessError(
                    1, cmd, stderr="Video codec hevc not compatible with flv"
                )
            Path(cmd[-1]).write_bytes(b"norm")
            return mock.Mock(returncode=0, stdout="", stderr="")

        with mock.patch("live_recorder.subprocess.run", side_effect=fake_run):
            with self.assertRaises(subprocess.CalledProcessError):
                self.recorder.normalize_concat_part(part)
        self.assertEqual(len(calls), 1)

    @mock.patch.object(TranscodeQueue, "enqueue_path", lambda *args: None)
    def test_concat_keeps_parts_when_normalize_fails(self):
        url = "https://live.bilibili.com/1207185"
        session = self.recorder.start_or_get_recording_session(
            url, "title", "flv", datetime(2026, 6, 14, 22, 39, 55)
        )
        part1 = session.next_part_path()
        part2 = session.next_part_path()
        self.write_part(part1)
        self.write_part(part2)
        session.parts.extend([part1, part2])

        def fake_concat(cmd, *args, **kwargs):
            Path(cmd[-1]).write_bytes(b"final")
            return mock.Mock(returncode=0, stdout="", stderr="")

        with (
            mock.patch.object(
                self.recorder,
                "probe_part_meta",
                return_value=self._meta(300.0),
            ),
            mock.patch.object(
                self.recorder,
                "normalize_concat_part",
                side_effect=RuntimeError("remux failed"),
            ),
            mock.patch("live_recorder.subprocess.run", side_effect=fake_concat),
        ):
            self.recorder.finish_recording_session(url)

        # 归一化失败时绝不能退回带绝对时间戳的原片去合并，
        # 保留分片等人工处理，且不产出坏文件。
        output_path = self.tmpdir / "output" / session.filename
        self.assertFalse(output_path.exists())
        self.assertTrue(part1.exists())
        self.assertTrue(part2.exists())
        self.assertTrue(session.parts_dir.exists())

    def make_douyu_recorder(self):
        return Douyu(
            {
                "output": str(self.tmpdir / "output"),
                "tempfolder": str(self.tmpdir / "temp"),
            },
            {"platform": "Douyu", "id": "1769784", "name": "test"},
        )

    def test_douyu_get_live_requests_highest_quality(self):
        recorder = self.make_douyu_recorder()
        try:
            calls = []

            async def fake_get_js():
                js = mock.Mock()
                js.call.return_value = "v=1&sign=abc"
                return js

            async def fake_request(method, url, **kwargs):
                params = kwargs.get("params", {})
                calls.append(params.get("rate"))
                response = mock.Mock()
                response.json.return_value = {
                    "error": 0,
                    "msg": "ok",
                    "data": {
                        "rtmp_url": "https://cdn.example.com/live",
                        "rtmp_live": "1769784rABC.flv?expire=0&wsAuth=x",
                    },
                }
                return response

            with (
                mock.patch.object(recorder, "get_js", side_effect=fake_get_js),
                mock.patch.object(recorder, "request", side_effect=fake_request),
            ):
                live_url = asyncio.run(recorder.get_live())

            self.assertIn("1769784rABC.flv", live_url)
            self.assertEqual(calls, [0])
        finally:
            asyncio.run(recorder.client.aclose())


if __name__ == "__main__":
    unittest.main()
