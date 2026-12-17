import asyncio
import fcntl
import json
import os
import queue
import re
import shutil
import subprocess
import sys
import threading
import time
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field, fields as dataclass_fields
from http.cookies import SimpleCookie
from pathlib import Path
from typing import Any, ClassVar, Dict, List, Optional, Tuple, Union
from urllib.parse import parse_qs
from datetime import datetime
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import anyio
import ffmpeg
import httpx
import jsengine
import streamlink
from httpx_socks import AsyncProxyTransport
from jsonpath_ng.ext import parse
from loguru import logger
from streamlink.options import Options
from streamlink.session.http import TLSSecLevel1Adapter
from streamlink.stream.hls.hls import HLSStream
from streamlink.stream.http import HTTPStream
from streamlink.stream.stream import StreamIO
from streamlink_cli.main import open_stream
from streamlink_cli.output import FileOutput
from streamlink_cli.streamrunner import StreamRunner


@dataclass
class RecordingSession:
    recorder_key: str
    url: str
    title: str
    source_format: str
    target_format: str
    recorded_at: datetime
    filename: str
    parts_dir: Path
    parts: List[Path] = field(default_factory=list)
    part_index: int = 0

    def next_part_path(self) -> Path:
        self.part_index += 1
        return self.parts_dir / f"part-{self.part_index:04d}.{self.source_format}"


recording: Dict[str, Any] = {}
recording_sessions: Dict[str, RecordingSession] = {}


def write_video_nfo(
    video_path: Path,
    nfo_mode: Optional[str],
    title: str,
    recorder_name: str,
    platform: str,
    recorded_at: datetime,
    flag: str = "",
) -> None:
    if not nfo_mode:
        return

    mode = str(nfo_mode).strip().lower()
    if mode == "movie":
        root = ET.Element("movie")
        ET.SubElement(root, "title").text = title
        ET.SubElement(root, "originaltitle").text = f"{recorder_name} - {title}"
        ET.SubElement(root, "year").text = recorded_at.strftime("%Y")
        ET.SubElement(root, "premiered").text = recorded_at.strftime("%Y-%m-%d")
        ET.SubElement(root, "studio").text = platform
        ET.SubElement(root, "plot").text = (
            f"平台：{platform}\n"
            f"主播：{recorder_name}\n"
            f"录制时间：{recorded_at.strftime('%Y-%m-%d %H:%M:%S')}"
        )
    elif mode == "tvshow":
        root = ET.Element("episodedetails")
        ET.SubElement(root, "title").text = title
        ET.SubElement(root, "showtitle").text = recorder_name
        ET.SubElement(root, "season").text = recorded_at.strftime("%Y%m%d")
        ET.SubElement(root, "episode").text = recorded_at.strftime("%H%M%S")
        ET.SubElement(root, "aired").text = recorded_at.strftime("%Y-%m-%d")
        ET.SubElement(root, "premiered").text = recorded_at.strftime("%Y-%m-%d")
        ET.SubElement(root, "year").text = recorded_at.strftime("%Y")
        ET.SubElement(root, "studio").text = platform
        ET.SubElement(root, "plot").text = (
            f"平台：{platform}\n"
            f"主播：{recorder_name}\n"
            f"录制时间：{recorded_at.strftime('%Y-%m-%d %H:%M:%S')}"
        )
    else:
        logger.warning(
            f'{flag}未知nfo_mode配置："{nfo_mode}"，跳过NFO生成'
        )
        return

    nfo_path = video_path.with_suffix(".nfo")
    ET.ElementTree(root).write(nfo_path, encoding="utf-8", xml_declaration=True)
    logger.info(f"{flag}NFO文件已生成：{nfo_path}")


@dataclass
class TranscodeJob:
    job_dir: Path
    status: str = "pending"
    source_name: str = ""
    title: str = ""
    recorded_at: str = ""
    output_path: str = ""
    delete_source: bool = False
    nfo_mode: Optional[str] = None
    platform: str = ""
    recorder_name: str = ""
    flag: str = ""
    created_at: str = ""
    error: str = ""

    @property
    def meta_path(self) -> Path:
        return self.job_dir / "job.json"

    @property
    def source_path(self) -> Path:
        return self.job_dir / "source.mp4"

    @property
    def part_path(self) -> Path:
        return self.job_dir / "output.mkv.part"

    @property
    def log_path(self) -> Path:
        return self.job_dir / "ffmpeg.log"

    @classmethod
    def load(cls, job_dir: Path) -> "TranscodeJob":
        data = json.loads((job_dir / "job.json").read_text(encoding="utf-8"))
        known = {f.name for f in dataclass_fields(cls) if f.name != "job_dir"}
        return cls(job_dir=job_dir, **{k: v for k, v in data.items() if k in known})

    def save(self) -> None:
        data = {
            f.name: getattr(self, f.name)
            for f in dataclass_fields(self)
            if f.name != "job_dir"
        }
        tmp_path = self.job_dir / "job.json.tmp"
        tmp_path.write_text(
            json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        os.replace(tmp_path, self.meta_path)


class TranscodeQueue:
    DEFAULT_BITRATE_PERCENT = 65
    DEFAULT_TARGET_KBPS = 6000
    DEFAULT_AUDIO_KBPS = 320
    # 系统 ffmpeg 的 QSV 编码会话在部分环境不可用，优先使用 jellyfin-ffmpeg 自带的 ffmpeg/ffprobe
    JELLYFIN_FFMPEG = "/usr/lib/jellyfin-ffmpeg/ffmpeg"
    JELLYFIN_FFPROBE = "/usr/lib/jellyfin-ffmpeg/ffprobe"

    _registry: ClassVar[Dict[str, "TranscodeQueue"]] = {}

    def __init__(self, root: Path, config: dict):
        self.root = Path(root)
        self.config = config
        self.ffmpeg = self.resolve_binary(self.JELLYFIN_FFMPEG, "ffmpeg")
        self.ffprobe = self.resolve_binary(self.JELLYFIN_FFPROBE, "ffprobe")
        self.qsv_device = config.get("transcode_qsv_device") or ""
        try:
            self.bitrate_percent = int(
                config.get("transcode_bitrate_percent") or self.DEFAULT_BITRATE_PERCENT
            )
        except (TypeError, ValueError):
            self.bitrate_percent = self.DEFAULT_BITRATE_PERCENT
        self.job_queue: queue.Queue = queue.Queue()
        self.lock_path = self.root / ".queue.lock"
        self.worker: Optional[threading.Thread] = None
        self.worker_lock = threading.Lock()
        self.current_process: Optional[subprocess.Popen] = None
        self.stop_event = threading.Event()

    @staticmethod
    def resolve_binary(preferred: str, fallback: str) -> str:
        path = Path(preferred)
        if path.is_file() and os.access(path, os.X_OK):
            return preferred
        return fallback

    @classmethod
    def get(cls, config: Optional[dict]) -> Optional["TranscodeQueue"]:
        if not config or not config.get("transcode_enabled"):
            return None
        # 队列固定挂载在全局 tempfolder 下，忽略 per-user tempfolder，保证全局单队列单 worker
        base = config.get("tempfolder") or config.get("output") or "output"
        root = Path(base) / ".transcode_queue"
        instance = cls._registry.get(str(root))
        if instance is None:
            instance = cls(root, config)
            cls._registry[str(root)] = instance
        return instance

    @classmethod
    def shutdown_all(cls) -> None:
        for instance in cls._registry.values():
            instance.shutdown()

    def recover(self) -> None:
        if not self.root.exists():
            return
        for job_dir in sorted(path for path in self.root.iterdir() if path.is_dir()):
            if not (job_dir / "job.json").exists():
                continue
            try:
                job = TranscodeJob.load(job_dir)
            except Exception as error:
                logger.error(
                    f"[TranscodeQueue] 无法读取任务状态，跳过：{job_dir}\n{error}"
                )
                continue
            if job.status == "running":
                job.status = "pending"
                job.part_path.unlink(missing_ok=True)
                job.save()
                logger.warning(
                    f"[TranscodeQueue] 检测到中断的转码任务，已重置为待处理：{job.source_name}"
                )
            if job.status == "pending":
                self.enqueue_path(job_dir)

    def enqueue(
        self,
        recorder: "LiveRecoder",
        source_path: Path,
        final_name: str,
        title: str,
        recorded_at: datetime,
    ) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        job_dir = self.root / f"{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:8]}"
        job_dir.mkdir(exist_ok=False)
        target_source = job_dir / "source.mp4"
        if source_path.resolve() != target_source.resolve():
            shutil.move(str(source_path), str(target_source))
        job = TranscodeJob(
            job_dir=job_dir,
            status="pending",
            source_name=final_name,
            title=title,
            recorded_at=recorded_at.isoformat(),
            output_path=str(recorder.output_dir / f"{Path(final_name).stem}.mkv"),
            # delete_source 按入队时刻的配置快照，之后修改配置不影响已入队任务
            delete_source=bool(self.config.get("transcode_delete_source", False)),
            nfo_mode=recorder.nfo_mode,
            platform=recorder.platform,
            recorder_name=recorder.name,
            flag=recorder.flag,
            created_at=datetime.now().isoformat(),
        )
        job.save()
        self.enqueue_path(job_dir)
        logger.info(
            f"{recorder.flag}录制文件已加入转码队列：{final_name} -> {job.output_path}"
        )

    def enqueue_path(self, job_dir: Path) -> None:
        self.start_worker()
        self.job_queue.put(job_dir)

    def start_worker(self) -> None:
        with self.worker_lock:
            if self.worker and self.worker.is_alive():
                return
            self.worker = threading.Thread(
                target=self.worker_loop, name="transcode-worker", daemon=True
            )
            self.worker.start()

    def shutdown(self) -> None:
        self.stop_event.set()
        process = self.current_process
        if process and process.poll() is None:
            logger.warning("[TranscodeQueue] 正在终止运行中的转码任务，下次启动自动恢复")
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()

    def worker_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                job_dir = self.job_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                self.process_with_lock(job_dir)
            except Exception as error:
                logger.exception(
                    f"[TranscodeQueue] 转码任务处理异常：{job_dir}\n{error}"
                )
            finally:
                self.job_queue.task_done()

    def process_with_lock(self, job_dir: Path) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        lock_fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR)
        try:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                logger.warning(
                    "[TranscodeQueue] 另一实例正在占用转码队列，等待硬件编码器释放..."
                )
                fcntl.flock(lock_fd, fcntl.LOCK_EX)
            self.process_job(job_dir)
        finally:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
            os.close(lock_fd)

    def process_job(self, job_dir: Path) -> None:
        job = TranscodeJob.load(job_dir)
        if job.status != "pending" or self.stop_event.is_set():
            return
        if not job.source_path.exists():
            job.status = "failed"
            job.error = "source.mp4 不存在"
            job.save()
            logger.error(
                f"{job.flag or '[TranscodeQueue]'}转码任务缺少源文件：{job.source_name}"
            )
            return
        logger.info(f"{job.flag or '[TranscodeQueue]'}开始转码：{job.source_name}")
        job.status = "running"
        job.save()
        try:
            job.part_path.unlink(missing_ok=True)
            source_kbps = self.probe_source_kbps(job.source_path)
            target_kbps = max(1, source_kbps * self.bitrate_percent // 100)
            audio_kbps = self.probe_audio_kbps(job.source_path)
            cmd = self.build_ffmpeg_cmd(
                job.source_path, job.part_path, target_kbps, audio_kbps
            )
            returncode = self.run_ffmpeg(cmd, job.log_path)
            if returncode != 0:
                raise RuntimeError(f"ffmpeg 退出码：{returncode}")
            ok, detail = self.validate_output(job.part_path)
            if not ok:
                raise RuntimeError(detail)
            final_path = self.publish_output(job)
            try:
                self.write_job_nfo(job, final_path)
            except Exception as error:
                logger.warning(
                    f"[TranscodeQueue] NFO 生成失败（不影响转码结果）：{error}"
                )
            if job.delete_source:
                job.source_path.unlink(missing_ok=True)
            job.status = "completed"
            job.save()
            logger.info(f"{job.flag or '[TranscodeQueue]'}转码完成：{final_path}")
        except Exception as error:
            if self.stop_event.is_set():
                logger.warning(
                    f"[TranscodeQueue] 程序正在退出，转码任务保留现场待下次启动恢复：{job.source_name}"
                )
                return
            job.part_path.unlink(missing_ok=True)
            job.status = "failed"
            job.error = str(error)
            job.save()
            logger.error(
                f"{job.flag or '[TranscodeQueue]'}转码失败，已保留源文件与日志，"
                f"可排查后将 job.json 状态改回 pending 重试：{job.source_name}\n{error}"
            )

    def build_ffmpeg_cmd(
        self,
        source_path: Path,
        part_path: Path,
        target_kbps: int,
        audio_kbps: int,
    ) -> List[str]:
        cmd = [self.ffmpeg, "-y", "-hide_banner", "-nostdin", "-nostats"]
        if self.qsv_device:
            cmd.extend(["-qsv_device", self.qsv_device])
        cmd.extend(
            [
                # 软件解码：QSV 硬解输出的显存帧无法在录制中途分辨率变化时重建滤镜链
                "-c:v",
                "h264",
                "-i",
                str(source_path),
                "-map",
                "0:v:0",
                "-map",
                "0:a?",
                "-c:v",
                "hevc_qsv",
                "-low_power",
                "1",
                "-preset",
                "medium",
                "-profile:v",
                "main",
                "-b:v",
                f"{target_kbps}k",
                # 重编码音频以重建拼接点异常的时间轴，码率探测自源音频
                "-c:a",
                "aac",
                "-b:a",
                f"{audio_kbps}k",
                "-f",
                "matroska",
                str(part_path),
            ]
        )
        return cmd

    def run_ffmpeg(self, cmd: List[str], log_path: Path) -> int:
        with log_path.open("wb") as log_file:
            process = subprocess.Popen(cmd, stdout=log_file, stderr=subprocess.STDOUT)
            self.current_process = process
            try:
                return process.wait()
            finally:
                self.current_process = None

    def probe_source_kbps(self, source_path: Path) -> int:
        try:
            result = subprocess.run(
                [
                    self.ffprobe,
                    "-v",
                    "quiet",
                    "-print_format",
                    "json",
                    "-show_format",
                    "-show_streams",
                    str(source_path),
                ],
                capture_output=True,
                text=True,
                timeout=60,
                check=True,
            )
            data = json.loads(result.stdout)
            video = next(
                (
                    stream
                    for stream in data.get("streams", [])
                    if stream.get("codec_type") == "video"
                ),
                {},
            )
            bitrate = video.get("bit_rate") or data.get("format", {}).get("bit_rate")
            kbps = int(int(bitrate) / 1000)
            if kbps > 0:
                return kbps
        except Exception as error:
            logger.warning(f"[TranscodeQueue] ffprobe 读取源视频码率失败：{error}")
        logger.warning(
            f"[TranscodeQueue] 未获取到源视频码率，使用默认目标码率 {self.DEFAULT_TARGET_KBPS}k"
        )
        return self.DEFAULT_TARGET_KBPS

    def probe_audio_kbps(self, source_path: Path) -> int:
        try:
            result = subprocess.run(
                [
                    self.ffprobe,
                    "-v",
                    "quiet",
                    "-print_format",
                    "json",
                    "-show_streams",
                    str(source_path),
                ],
                capture_output=True,
                text=True,
                timeout=60,
                check=True,
            )
            data = json.loads(result.stdout)
            audio = next(
                (
                    stream
                    for stream in data.get("streams", [])
                    if stream.get("codec_type") == "audio"
                ),
                {},
            )
            bitrate = audio.get("bit_rate")
            kbps = int(int(bitrate) / 1000)
            if kbps > 0:
                return kbps
        except Exception as error:
            logger.warning(f"[TranscodeQueue] ffprobe 读取源音频码率失败：{error}")
        logger.warning(
            f"[TranscodeQueue] 未获取到源音频码率，使用默认音频码率 {self.DEFAULT_AUDIO_KBPS}k"
        )
        return self.DEFAULT_AUDIO_KBPS

    def validate_output(self, part_path: Path) -> Tuple[bool, str]:
        if not part_path.exists() or part_path.stat().st_size == 0:
            return False, "转码输出为空"
        try:
            result = subprocess.run(
                [
                    self.ffprobe,
                    "-v",
                    "error",
                    "-print_format",
                    "json",
                    "-show_format",
                    "-show_streams",
                    str(part_path),
                ],
                capture_output=True,
                text=True,
                timeout=60,
                check=True,
            )
            data = json.loads(result.stdout)
        except Exception as error:
            return False, f"ffprobe 无法读取转码输出：{error}"
        video = next(
            (
                stream
                for stream in data.get("streams", [])
                if stream.get("codec_type") == "video"
            ),
            {},
        )
        if video.get("codec_name") != "hevc":
            return False, f"转码输出视频编码不是 hevc：{video.get('codec_name')}"
        if "matroska" not in str(data.get("format", {}).get("format_name", "")):
            return False, "转码输出容器不是 matroska"
        return True, ""

    def publish_output(self, job: TranscodeJob) -> Path:
        final_path = Path(job.output_path)
        final_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.replace(job.part_path, final_path)
        except OSError:
            # 队列目录与输出目录跨文件系统时 rename 不可用，回退为移动
            shutil.move(str(job.part_path), str(final_path))
        return final_path

    def write_job_nfo(self, job: TranscodeJob, video_path: Path) -> None:
        write_video_nfo(
            video_path,
            nfo_mode=job.nfo_mode,
            title=job.title,
            recorder_name=job.recorder_name,
            platform=job.platform,
            recorded_at=datetime.fromisoformat(job.recorded_at),
            flag=job.flag or "[TranscodeQueue]",
        )


class LiveRecoder:
    def __init__(self, config: dict, user: dict):
        self.config = config
        self.id = user["id"]
        self.platform = user["platform"]
        self.name = user.get("name", self.id)
        self.flag = f"[{self.platform}][{self.name}]"

        self.interval = user.get("interval", 10)
        self.crypto_js_url = user.get("crypto_js_url", "")
        self.headers = user.get(
            "headers",
            {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/147.0.0.0 Safari/537.36"
            },
        )
        self.cookies = user.get("cookies")
        self.format = user.get("format", config.get("format"))
        self.nfo_mode = user.get("nfo_mode", config.get("nfo_mode"))
        self.proxy = user.get("proxy", config.get("proxy"))
        self.stream_timeout = user.get(
            "stream_timeout", config.get("stream_timeout", 60)
        )
        self.stream_segment_timeout = user.get(
            "stream_segment_timeout", config.get("stream_segment_timeout", 60)
        )
        self.output = user.get("output", config.get("output", "output"))
        self.tempfolder = user.get("tempfolder", config.get("tempfolder")) or None
        self.output_dir = Path(self.output)
        self.temp_dir = Path(self.tempfolder) if self.tempfolder else self.output_dir
        self.blackwords = user.get("blackwords", "")
        self.disable_hours = user.get("disable_hours", "")
        self.whitewords = user.get("whitewords", "")
        if not self.crypto_js_url:
            self.crypto_js_url = "https://cdnjs.cloudflare.com/ajax/libs/crypto-js/4.1.1/crypto-js.min.js"
        self.get_cookies()
        self.client = self.get_client()

    def is_disabled_now(self) -> bool:
        """
        判断当前时间是否处于禁用时段。
        disable_hours 格式: "HH:MM-HH:MM" 或 "HH:MM-HH:MM/Timezone"
        返回 True 表示当前处于禁用时段，应跳过录制。
        """
        field = self.disable_hours
        if not field:
            return False

        range_part, tz_name = field, ""
        for sep in ("/", " "):
            if sep in field:
                parts = field.rsplit(sep, 1)
                if len(parts) == 2 and parts[1].strip():
                    range_part, tz_name = parts[0].strip(), parts[1].strip()
                    break

        try:
            tz = ZoneInfo(tz_name) if tz_name else None
        except ZoneInfoNotFoundError:
            logger.warning(f'{self.flag} 无效时区 "{tz_name}"，回退到系统时区')
            tz = None

        now = datetime.now(tz=tz)
        now_minutes = now.hour * 60 + now.minute

        try:
            start_str, end_str = range_part.split("-", 1)
            sh, sm = map(int, start_str.split(":"))
            eh, em = map(int, end_str.split(":"))
        except ValueError:
            logger.warning(
                f'{self.flag} disable_hours 格式错误："{field}"，忽略禁用时段'
            )
            return False

        s = sh * 60 + sm
        e = eh * 60 + em

        if s < e:
            # 普通时间段，如 02:00-08:00
            return s <= now_minutes < e
        else:
            # 跨午夜，如 23:00-06:00
            return now_minutes >= s or now_minutes < e

    async def start(self):
        self.ssl = True
        self.mState = 0
        self.ssl = True
        self.mState = 0
        self.recover_orphan_recording_sessions()
        while True:
            try:
                # 禁用时段检查：在禁用时间内只等待，不发起任何请求
                if self.is_disabled_now():
                    self.finish_missing_recording_sessions(active_urls=[])
                    logger.info(
                        f"{self.flag} 处于禁用时段（{self.disable_hours}），跳过检测"
                    )
                    await asyncio.sleep(60)
                    continue
                logger.info(f"{self.flag}正在检测直播状态")
                logger.info(f"预配置刷新间隔：{self.interval}s")
                try:
                    await self.run()
                except Exception as run_error:
                    logger.error(f"{self.flag}直播检测内部错误\n{repr(run_error)}")
                state = self.mState
                timeI = self.interval
                if state == "1" or self.has_pending_recording_session():
                    timeI = 2
                logger.info(f"->直播状态：{state}  实际刷新间隔：{timeI}s")
                await asyncio.sleep(timeI)
            except ConnectionError as error:
                if "直播检测请求协议错误" not in str(error):
                    logger.error(error)
                await self.client.aclose()
                self.client = self.get_client()
            except Exception as error:
                logger.exception(f"{self.flag}直播检测错误\n{repr(error)}")

    async def run(self):
        pass

    async def request(self, method, url, **kwargs):
        try:
            response = await self.client.request(method, url, **kwargs)
            return response
        except httpx.ProtocolError as error:
            raise ConnectionError(f"{self.flag}直播检测请求协议错误\n{error}")
        except httpx.HTTPStatusError as error:
            raise ConnectionError(
                f"{self.flag}直播检测请求状态码错误\n{error}\n{response.text}"
            )
        except httpx.HTTPStatusError as error:
            raise ConnectionError(
                f"{self.flag}直播检测请求状态码错误\n{error}\n{response.text}"
            )
        except anyio.EndOfStream as error:
            raise ConnectionError(f"{self.flag}直播检测代理错误\n{error}")
        except httpx.HTTPError as error:
            logger.error("网络异常 重试...")
            raise ConnectionError(f"{self.flag}直播检测请求错误\n{repr(error)}")

        except httpx.HTTPError as error:
            logger.error("网络异常 重试...")
            raise ConnectionError(f"{self.flag}直播检测请求错误\n{repr(error)}")

    def get_client(self):
        client_kwargs = {
            "http2": True,
            "timeout": self.interval,
            "limits": httpx.Limits(
                max_keepalive_connections=100, keepalive_expiry=self.interval * 2
            ),
            "headers": self.headers,
            "cookies": self.cookies,
        }
        # 检查是否有设置代理
        if self.proxy:
            if "socks" in self.proxy:
                client_kwargs["transport"] = AsyncProxyTransport.from_url(self.proxy)
            else:
                client_kwargs["proxies"] = self.proxy
        return httpx.AsyncClient(**client_kwargs)

    def get_cookies(self):
        if self.cookies:
            cookies = SimpleCookie()
            cookies.load(self.cookies)
            self.cookies = {k: v.value for k, v in cookies.items()}

    def get_filename(self, title, format, recorded_at: Optional[datetime] = None):
        recorded_at = recorded_at or datetime.now()
        live_time = recorded_at.strftime("%Y.%m.%d %H.%M.%S")
        # 文件名特殊字符转换为全角字符
        char_dict = {
            '"': "＂",
            "*": "＊",
            ":": "：",
            "<": "＜",
            ">": "＞",
            "?": "？",
            "/": "／",
            "\\": "＼",
            "|": "｜",
        }
        for half, full in char_dict.items():
            title = title.replace(half, full)
        filename = f"[{live_time}]{self.flag}{title[:50]}.{format}"
        return filename

    def get_streamlink(self):
        session = streamlink.session.Streamlink(
            {
                "stream-timeout": self.stream_timeout,
                "stream-segment-timeout": self.stream_segment_timeout,
            }
        )
        ssl = self.ssl
        logger.info(f"是否验证SSL：{ssl}")
        session.set_option("http-ssl-verify", ssl)
        # 添加streamlink的http相关选项
        if proxy := self.proxy:
            # 代理为socks5时，streamlink的代理参数需要改为socks5h，防止部分直播源获取失败
            if "socks" in proxy:
                proxy = proxy.replace("://", "h://")
            session.set_option("http-proxy", proxy)
        if self.headers:
            session.set_option("http-headers", self.headers)
        if self.cookies:
            session.set_option("http-cookies", self.cookies)
        return session

    def get_record_path(self, filename: str) -> Path:
        return self.temp_dir / filename

    def get_output_path(self, filename: str) -> Path:
        return self.output_dir / filename

    def get_recording_key(self, url: str) -> str:
        return f"{self.flag}:{url}"

    def has_pending_recording_session(self, url: Optional[str] = None) -> bool:
        if url is not None:
            return self.get_recording_key(url) in recording_sessions
        prefix = f"{self.flag}:"
        return any(key.startswith(prefix) for key in recording_sessions)

    def finish_missing_recording_sessions(self, active_urls) -> None:
        prefix = f"{self.flag}:"
        for key, session in list(recording_sessions.items()):
            if key.startswith(prefix) and session.url not in active_urls:
                self.finish_recording_session(session.url)

    def recover_orphan_recording_sessions(self) -> None:
        if not self.temp_dir.exists():
            return

        marker = self.flag
        source_formats = ("flv", "ts", "mp4")
        for parts_dir in sorted(self.temp_dir.glob("*.parts")):
            failed_marker = parts_dir / ".recover_failed"
            if failed_marker.exists():
                logger.warning(f"{self.flag}跳过已标记恢复失败的片段目录：{parts_dir}")
                continue

            stem = parts_dir.name[: -len(".parts")]
            if marker not in stem:
                continue
            if any(
                session.parts_dir == parts_dir
                for session in recording_sessions.values()
            ):
                continue

            parts = []
            source_format = None
            for format in source_formats:
                parts = sorted(parts_dir.glob(f"part-*.{format}"))
                if parts:
                    source_format = format
                    break
            if not parts or not source_format:
                continue

            target_format = self.format or source_format
            session = RecordingSession(
                recorder_key=f"{self.flag}:orphan:{parts_dir}",
                url=f"orphan:{parts_dir}",
                title=stem,
                source_format=source_format,
                target_format=target_format,
                recorded_at=datetime.fromtimestamp(parts_dir.stat().st_mtime),
                filename=f"{stem}.{target_format}",
                parts_dir=parts_dir,
                parts=parts,
                part_index=len(parts),
            )
            recording_sessions[session.recorder_key] = session
            logger.info(f"{self.flag}发现未完成录制片段，尝试恢复：{session.filename}")
            self.finish_recording_session(session.url)
            if session.recorder_key in recording_sessions:
                failed_marker.write_text(
                    "Automatic recovery failed. Source parts are preserved.\n",
                    encoding="utf-8",
                )
                recording_sessions.pop(session.recorder_key, None)

    def start_or_get_recording_session(
        self, url: str, title: str, source_format: str, recorded_at: datetime
    ) -> RecordingSession:
        key = self.get_recording_key(url)
        if session := recording_sessions.get(key):
            return session

        target_format = self.format or source_format
        filename = self.get_filename(title, target_format, recorded_at)
        stem = Path(filename).stem
        parts_dir = self.temp_dir / f"{stem}.parts"
        session = RecordingSession(
            recorder_key=key,
            url=url,
            title=title,
            source_format=source_format,
            target_format=target_format,
            recorded_at=recorded_at,
            filename=filename,
            parts_dir=parts_dir,
        )
        recording_sessions[key] = session
        return session

    def finalize_session_output(
        self, session: RecordingSession, source_path: Path
    ) -> Optional[Path]:
        final_temp_path = session.parts_dir.parent / session.filename
        if source_path.resolve() != final_temp_path.resolve():
            shutil.move(str(source_path), str(final_temp_path))
        return self.finalize_recorded_file(
            final_temp_path, session.filename, session.title, session.recorded_at
        )

    def finalize_recorded_file(
        self, source_path: Path, final_name: str, title: str, recorded_at: datetime
    ) -> Optional[Path]:
        transcode_queue = TranscodeQueue.get(self.config)
        if transcode_queue is None:
            output_path = self.finalize_recording(source_path)
            self.write_nfo(output_path, title, recorded_at)
            return output_path
        transcode_queue.enqueue(self, source_path, final_name, title, recorded_at)
        return None

    def concat_recording_parts(self, session: RecordingSession) -> Optional[Path]:
        valid_parts = []
        for part in session.parts:
            if not part.exists():
                continue
            if self.delete_incomplete_recording(part):
                continue
            valid_parts.append(part)

        if not valid_parts:
            return None
        if len(valid_parts) == 1 and session.target_format == session.source_format:
            return valid_parts[0]

        concat_list = session.parts_dir / "concat.txt"
        with concat_list.open("w", encoding="utf-8") as f:
            for part in valid_parts:
                escaped_path = str(part.resolve()).replace("'", r"'\''")
                f.write(f"file '{escaped_path}'\n")

        output_path = session.parts_dir / session.filename
        if output_path.exists():
            output_path.unlink()
        logger.info(f"{self.flag}开始合并录制片段：{session.filename}")
        try:
            (
                ffmpeg.input(str(concat_list), format="concat", safe=0)
                .output(
                    str(output_path),
                    **self.get_ffmpeg_output_kwargs(session.target_format),
                )
                .global_args("-hide_banner")
                .run()
            )
        except Exception:
            output_path.unlink(missing_ok=True)
            raise
        return output_path

    def get_ffmpeg_output_kwargs(self, format: Optional[str]) -> Dict[str, str]:
        kwargs = {"codec": "copy", "map_metadata": "-1"}
        if format and format.lower() in {"mp4", "m4v", "mov"}:
            kwargs["movflags"] = "faststart"
        return kwargs

    def finish_recording_session(self, url: str) -> None:
        key = self.get_recording_key(url)
        session = recording_sessions.get(key)
        if not session:
            return
        if url in recording:
            return

        try:
            recorded_path = self.concat_recording_parts(session)
            if not recorded_path:
                recording_sessions.pop(key, None)
                shutil.rmtree(session.parts_dir, ignore_errors=True)
                logger.warning(f"{self.flag}没有可保留的录制片段：{session.filename}")
                return
            self.finalize_session_output(session, recorded_path)
        except Exception as error:
            logger.exception(
                f"{self.flag}录制片段合并失败，已保留片段：{session.filename}\n{error}"
            )
            return

        recording_sessions.pop(key, None)
        shutil.rmtree(session.parts_dir, ignore_errors=True)
        logger.info(f"{self.flag}录制片段已合并并清理：{session.filename}")

    def finalize_recording(self, recorded_path: Path) -> Path:
        output_path = self.get_output_path(recorded_path.name)
        if recorded_path.resolve() == output_path.resolve():
            return output_path
        output_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(recorded_path), str(output_path))
        logger.info(f"{self.flag}录制文件已移动到输出目录：{output_path}")
        return output_path

    def delete_incomplete_recording(self, recorded_path: Path) -> bool:
        max_size = 10 * 1024 * 1024
        file_size = recorded_path.stat().st_size
        if file_size > max_size:
            return False

        recorded_path.unlink()
        logger.warning(
            f"{self.flag}录制文件体积仅{file_size / 1024 / 1024:.2f}MB，"
            f"判定为不完全片段并删除：{recorded_path}"
        )
        return True

    def write_nfo(self, video_path: Path, title: str, recorded_at: datetime) -> None:
        write_video_nfo(
            video_path,
            nfo_mode=self.nfo_mode,
            title=title,
            recorder_name=self.name,
            platform=self.platform,
            recorded_at=recorded_at,
            flag=self.flag,
        )

    def run_record(self, stream: Union[StreamIO, HTTPStream], url, title, format):
        recorded_at = datetime.now()
        filename = self.get_filename(title, self.format or format, recorded_at)
        if stream:
            session = self.start_or_get_recording_session(
                url, title, format, recorded_at
            )
            filename = session.filename
            record_path = session.next_part_path()
            logger.info(f"{self.flag}开始录制分段：{record_path.name} -> {filename}")
            try:
                recorded_path = self.stream_writer(stream, url, record_path)
                if recorded_path and self.delete_incomplete_recording(recorded_path):
                    recorded_path = None
                if recorded_path:
                    session.parts.append(recorded_path)
                    logger.info(f"{self.flag}录制分段已保存：{recorded_path}")
            finally:
                recording.pop(url, None)
                logger.info(f"{self.flag}停止录制分段：{record_path.name}")
        else:
            logger.error(f"{self.flag}无可用直播源：{filename}")

    def run_record_with_streamlink_cli(self, url, title, format):
        recorded_at = datetime.now()
        filename = self.get_filename(title, format, recorded_at)
        record_path = self.get_record_path(filename)
        streamlink_executable = shutil.which("streamlink")
        if not streamlink_executable:
            venv_streamlink = Path(sys.executable).with_name("streamlink")
            if venv_streamlink.exists():
                streamlink_executable = str(venv_streamlink)
        cmd = [
            streamlink_executable or "streamlink",
            url,
            "best",
            "--force",
            "-o",
            str(record_path),
        ]
        if not self.ssl:
            cmd.append("--http-no-ssl-verify")
        if proxy := self.proxy:
            if "socks" in proxy:
                proxy = proxy.replace("://", "h://")
            cmd.extend(["--http-proxy", proxy])
        if self.headers:
            for key, value in self.headers.items():
                cmd.extend(["--http-header", f"{key}={value}"])
        if self.cookies:
            for key, value in self.cookies.items():
                cmd.extend(["--http-cookie", f"{key}={value}"])

        logger.info(f"{self.flag}开始调用streamlink录制：{filename}")
        logger.info(f"{self.flag}streamlink输出文件：{record_path}")
        try:
            record_path.parent.mkdir(parents=True, exist_ok=True)
            process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                bufsize=1,
            )
            recording[url] = process
            logger.info(f"{self.flag}正在录制：{filename}")
            if process.stdout:
                for line in process.stdout:
                    line = line.strip()
                    if line:
                        logger.info(f"{self.flag}streamlink: {line}")
            returncode = process.wait()
            if returncode == 0:
                if self.delete_incomplete_recording(record_path):
                    record_path = None
                elif self.format and self.format != format:
                    record_path = self.run_ffmpeg(record_path)
                if record_path:
                    self.finalize_recorded_file(
                        record_path, record_path.name, title, recorded_at
                    )
            else:
                logger.warning(
                    f"{self.flag}streamlink录制结束，退出码：{returncode}：{filename}"
                )
        except FileNotFoundError:
            logger.error(f"{self.flag}未找到streamlink命令，无法录制：{filename}")
        except Exception as error:
            logger.exception(f"{self.flag}streamlink录制错误：{filename}\n{error}")
        finally:
            recording.pop(url, None)
            logger.info(f"{self.flag}停止录制：{filename}")

    def stream_writer(self, stream, url, record_path: Path) -> Optional[Path]:
        filename = record_path.name
        logger.info(f"{self.flag}获取到直播流链接：{filename}\n{stream.url}")
        output = FileOutput(record_path)
        recorded_path = None
        try:
            stream_fd, prebuffer = open_stream(stream)
            record_path.parent.mkdir(parents=True, exist_ok=True)
            output.open()
            recording[url] = (stream_fd, output)
            logger.info(f"{self.flag}正在录制：{filename}")
            StreamRunner(stream_fd, output).run(prebuffer)
            recorded_path = record_path
        except Exception as error:
            if "timeout" in str(error):
                logger.warning(
                    f"{self.flag}直播录制超时，请检查主播是否正常开播或网络连接是否正常：{filename}\n{error}"
                )
            elif re.search("SSL: CERTIFICATE_VERIFY_FAILED", str(error)):
                logger.warning(
                    f"{self.flag}SSL错误，将取消SSL验证：{filename}\n{error}"
                )
                self.ssl = False
            elif re.search("SSL: CERTIFICATE_VERIFY_FAILED", str(error)):
                logger.warning(
                    f"{self.flag}SSL错误，将取消SSL验证：{filename}\n{error}"
                )
                self.ssl = False
            elif re.search(
                "(Unable to open URL|No data returned from stream)", str(error)
            ):
                logger.warning(
                    f"{self.flag}直播流打开错误，请检查主播是否正常开播：{filename}\n{error}"
                )
            else:
                logger.exception(f"{self.flag}直播录制错误：{filename}\n{error}")
        finally:
            output.close()

        if recorded_path:
            return recorded_path
        if record_path.exists() and record_path.stat().st_size > 0:
            logger.info(f"{self.flag}录制异常结束，保留已写入文件继续后处理：{filename}")
            return record_path
        return None

    def run_ffmpeg(self, recorded_path: Path) -> Path:
        filename = recorded_path.name
        logger.info(f"{self.flag}开始ffmpeg封装：{filename}")
        new_recorded_path = recorded_path.with_suffix(f".{self.format}")
        ffmpeg.input(str(recorded_path)).output(
            str(new_recorded_path), **self.get_ffmpeg_output_kwargs(self.format)
        ).global_args("-hide_banner").run()
        os.remove(recorded_path)
        return new_recorded_path


class Bilibili(LiveRecoder):
    async def run(self):
        url = f"https://live.bilibili.com/{self.id}"
        if url not in recording:
            req = await self.request(
                method="GET",
                url="https://api.live.bilibili.com/room/v1/Room/get_info",
                params={"room_id": self.id},
            )
            response = req.json()
            if response["data"]["live_status"] == 1:
                self.mState = "1"
                title = response["data"]["title"]
                stream = (
                    self.get_streamlink().streams(url).get("best")
                )  # HTTPStream[flv]
                match = 0
                if self.whitewords == "":
                    match = 1
                else:
                    pattern = re.compile(self.whitewords)
                    if pattern.search(title):
                        match = 1
                    else:
                        match = 0
                        logger.info(f"标题不包含白名单内容:{self.whitewords}，暂不录制")
                if self.blackwords == "":
                    match = match + 1
                else:
                    pattern = re.compile(self.blackwords)
                    if pattern.search(title):
                        pass
                        logger.info(f"标题包含黑名单内容:{self.blackwords}，暂不录制")
                    else:
                        match = match + 1
                if match == 2:
                    await asyncio.to_thread(self.run_record, stream, url, title, "flv")
            else:
                self.mState = 0
                self.ssl = True
                self.finish_recording_session(url)


class DouyuTLSAdapter(TLSSecLevel1Adapter):
    """斗鱼直播流专用的 TLS 适配器

    斗鱼部分 CDN 边缘节点（如 *.edgesrv.com:8443）只支持非前向保密的加密套件，
    这些套件在 OpenSSL 3.x 默认安全级别（SECLEVEL=2）下被禁用，握手会被服务端
    以 SSLV3_ALERT_HANDSHAKE_FAILURE 拒绝；另有部分节点域名包含下划线
    （如 2406_8880_0_3__34.bytefcdnrd.com），无法通过证书主机名校验。
    与 streamlink 上游 douyu 插件的 TLSPartialVerifyAdapter 处理一致。
    """

    def init_poolmanager(self, *args, **kwargs):
        # SSLContextAdapter 会在发送请求时把 check_hostname 重置为 True，
        # 因此通过 assert_hostname 关闭主机名校验，同时保留证书链校验
        kwargs["assert_hostname"] = False
        return super().init_poolmanager(*args, **kwargs)

    def proxy_manager_for(self, *args, **kwargs):
        # SSLContextAdapter.proxy_manager_for 只透传 ssl_context，需要同样透传 assert_hostname
        kwargs["assert_hostname"] = False
        return super().proxy_manager_for(*args, **kwargs)


class Douyu(LiveRecoder):
    def get_streamlink(self):
        session = super().get_streamlink()
        session.http.mount("https://", DouyuTLSAdapter())
        return session

    async def run(self):
        url = f"https://www.douyu.com/{self.id}"
        if url not in recording:
            response = (
                await self.request(
                    method="GET",
                    url=f"https://open.douyucdn.cn/api/RoomApi/room/{self.id}",
                )
            ).json()
            state = response["data"]["room_status"]
            self.mState = state
            logger.info(
                f"直播状态[1已开播，2未开播]：{state} 上一次开播时间：{response['data']['start_time']}"
            )
            if state == "1":
                liveUrl = await self.get_live()
                if liveUrl != "":
                    title = response["data"]["room_name"]
                    stream = HTTPStream(
                        self.get_streamlink(), liveUrl
                    )  # HTTPStream[flv]
                    await asyncio.to_thread(self.run_record, stream, url, title, "flv")
            else:
                self.ssl = True
                self.finish_recording_session(url)

    async def get_js(self):
        response = (
            await self.request(
                method="POST",
                url=f"https://www.douyu.com/swf_api/homeH5Enc?rids={self.id}",
            )
        ).json()
        js_enc = response["data"][f"room{self.id}"]
        crypto_js = (await self.request(method="GET", url=self.crypto_js_url)).text
        return jsengine.JSEngine(js_enc + crypto_js)

    async def get_live(self):
        did = uuid.uuid4().hex
        tt = str(int(time.time()))
        params = {"cdn": "tct-h5", "did": did, "tt": tt, "rate": 0}
        js = await self.get_js()
        query = js.call("ub98484234", self.id, did, tt)
        params.update({k: v[0] for k, v in parse_qs(query).items()})
        response = (
            await self.request(
                method="POST",
                url=f"https://www.douyu.com/lapi/live/getH5Play/{self.id}",
                params=params,
            )
        ).json()
        if response["data"] == "" and response["msg"] != "":
            logger.info(f"直播状态：{response['error']} {response['msg']}")
            return ""
        return f"{response['data']['rtmp_url']}/{response['data']['rtmp_live']}"


class Huya(LiveRecoder):
    async def run(self):
        url = f"https://www.huya.com/{self.id}"
        if url not in recording:
            response = (await self.request(method="GET", url=url)).text
            if '"isOn":true' in response:
                self.mState = "1"
                title = re.search('"introduction":"(.*?)"', response).group(1)
                await asyncio.to_thread(
                    self.run_record_with_streamlink_cli, url, title, "flv"
                )
            else:
                self.mState = 0
                self.finish_recording_session(url)


class Douyin(LiveRecoder):
    async def run(self):
        url = f"https://live.douyin.com/{self.id}"
        if url not in recording:
            try:
                if not self.client.cookies:
                    await self.client.get(url="https://live.douyin.com/")  # 获取ttwid
            except Exception as e:
                logger.error(f"get Douyin ttwid fail with error {e}")
            try:
                response = (
                    await self.request(
                        method="GET",
                        url="https://live.douyin.com/webcast/room/web/enter/",
                        params={
                            "aid": 6383,
                            "device_platform": "web",
                            "browser_language": "zh-CN",
                            "browser_platform": "Win32",
                            "browser_name": "Chrome",
                            "browser_version": "100.0.0.0",
                            "web_rid": self.id,
                        },
                    )
                ).json()
                is_live = False
                if data := response["data"]["data"]:
                    data = data[0]
                    if data["status"] == 2:
                        is_live = True
                        self.mState = "1"
                        title = data["title"]
                        live_url = ""
                        stream_data = json.loads(
                            data["stream_url"]["live_core_sdk_data"]["pull_data"][
                                "stream_data"
                            ]
                        )
                        for quality_code in ("origin", "uhd", "hd", "sd", "md", "ld"):
                            if quality_data := stream_data["data"].get(quality_code):
                                live_url = quality_data["main"]["flv"]
                                break
                        stream = HTTPStream(
                            self.get_streamlink(), live_url
                        )  # HTTPStream[flv]
                        await asyncio.to_thread(
                            self.run_record, stream, url, title, "flv"
                        )
                if not is_live:
                    self.mState = 0
                    self.finish_recording_session(url)
            except Exception as e:
                logger.warning(
                    f"{self.flag} 接口解析失败，尝试使用 Streamlink 直接录制：{e}"
                )

                try:
                    session = self.get_streamlink()
                    streams = session.streams(f"https://live.douyin.com/{self.id}")
                    if not streams:
                        logger.error(f"{self.flag} Streamlink 无法获取直播源")
                        return

                    best_stream = streams.get("best")
                    if not best_stream:
                        logger.error(f"{self.flag} Streamlink 未找到最佳流")
                        return
                    title = "streamlink"
                    await asyncio.to_thread(
                        self.run_record, best_stream, url, title, "flv"
                    )

                except Exception as err:
                    logger.error(f"{self.flag} Streamlink 录制失败：{err}")


class Youtube(LiveRecoder):
    async def run(self):
        response = (
            await self.request(
                method="POST",
                url="https://www.youtube.com/youtubei/v1/browse",
                params={
                    "key": "AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8",
                    "prettyPrint": False,
                },
                json={
                    "context": {
                        "client": {
                            "hl": "zh-CN",
                            "clientName": "MWEB",
                            "clientVersion": "2.20230101.00.00",
                            "timeZone": "Asia/Shanghai",
                        }
                    },
                    "browseId": self.id,
                    "params": "EgdzdHJlYW1z8gYECgJ6AA%3D%3D",
                },
            )
        ).json()
        jsonpath = parse("$..videoWithContextRenderer").find(response)
        active_urls = set()
        for match in jsonpath:
            video = match.value
            if '"style": "LIVE"' in json.dumps(video):
                url = f"https://www.youtube.com/watch?v={video['videoId']}"
                active_urls.add(url)
                title = video["headline"]["runs"][0]["text"]
                if url not in recording:
                    self.mState = "1"
                    stream = (
                        self.get_streamlink().streams(url).get("best")
                    )  # HLSStream[mpegts]
                    # FIXME:多开直播间中断
                    match = 0
                    if self.whitewords == "":
                        match = 1
                    else:
                        pattern = re.compile(self.whitewords)
                        if pattern.search(title):
                            match = 1
                        else:
                            match = 0
                            logger.info(
                                f"标题不包含白名单内容:{self.whitewords}，暂不录制"
                            )
                    if self.blackwords == "":
                        match = match + 1
                    else:
                        pattern = re.compile(self.blackwords)
                        if pattern.search(title):
                            pass
                            logger.info(
                                f"标题包含黑名单内容:{self.blackwords}，暂不录制"
                            )
                        else:
                            match = match + 1
                    if match == 2:
                        asyncio.create_task(
                            asyncio.to_thread(self.run_record, stream, url, title, "ts")
                        )
        if active_urls:
            self.mState = "1"
        else:
            self.mState = 0
        self.finish_missing_recording_sessions(active_urls)


class Twitch(LiveRecoder):
    async def run(self):
        url = f"https://www.twitch.tv/{self.id}"
        if url not in recording:
            response = (
                await self.request(
                    method="POST",
                    url="https://gql.twitch.tv/gql",
                    headers={"Client-Id": "kimne78kx3ncx6brgo4mv6wki5h1ko"},
                    json=[
                        {
                            "operationName": "StreamMetadata",
                            "variables": {"channelLogin": self.id},
                            "extensions": {
                                "persistedQuery": {
                                    "version": 1,
                                    "sha256Hash": "a647c2a13599e5991e175155f798ca7f1ecddde73f7f341f39009c14dbf59962",
                                }
                            },
                        }
                    ],
                )
            ).json()
            if response[0]["data"]["user"]["stream"]:
                self.mState = "1"
                title = response[0]["data"]["user"]["lastBroadcast"]["title"]
                options = Options()
                options.set("disable-ads", True)
                stream = (
                    self.get_streamlink().streams(url, options).get("best")
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")
            else:
                self.mState = 0
                self.finish_recording_session(url)


class Niconico(LiveRecoder):
    async def run(self):
        url = f"https://live.nicovideo.jp/watch/{self.id}"
        if url not in recording:
            response = (await self.request(method="GET", url=url)).text
            if '"content_status":"ON_AIR"' in response:
                self.mState = "1"
                title = json.loads(
                    re.search(
                        r'<script type="application/ld\+json">(.*?)</script>', response
                    ).group(1)
                )["name"]
                stream = (
                    self.get_streamlink().streams(url).get("best")
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")
            else:
                self.mState = 0
                self.finish_recording_session(url)


class Twitcasting(LiveRecoder):
    async def run(self):
        url = f"https://twitcasting.tv/{self.id}"
        if url not in recording:
            response = (
                await self.request(
                    method="GET",
                    url="https://twitcasting.tv/streamserver.php",
                    params={"target": self.id, "mode": "client"},
                )
            ).json()
            if response:
                self.mState = "1"
                response = (await self.request(method="GET", url=url)).text
                title = re.search(
                    '<meta name="twitter:title" content="(.*?)">', response
                ).group(1)
                stream = self.get_streamlink().streams(url).get("best")  # Stream[mp4]
                await asyncio.to_thread(self.run_record, stream, url, title, "mp4")
            else:
                self.mState = 0
                self.finish_recording_session(url)


class Afreeca(LiveRecoder):
    async def run(self):
        url = f"https://play.afreecatv.com/{self.id}"
        if url not in recording:
            response = (
                await self.request(
                    method="POST",
                    url="https://live.afreecatv.com/afreeca/player_live_api.php",
                    data={"bid": self.id},
                )
            ).json()
            if response["CHANNEL"]["RESULT"] != 0:
                self.mState = "1"
                title = response["CHANNEL"]["TITLE"]
                stream = (
                    self.get_streamlink().streams(url).get("best")
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")
            else:
                self.mState = 0
                self.finish_recording_session(url)


class Pandalive(LiveRecoder):
    async def run(self):
        url = f"https://www.pandalive.co.kr/live/play/{self.id}"
        if url not in recording:
            response = (
                await self.request(
                    method="POST",
                    url="https://api.pandalive.co.kr/v1/live/play",
                    headers={"x-device-info": '{"t":"webMobile","v":"1.0","ui":0}'},
                    data={"action": "watch", "userId": self.id},
                )
            ).json()
            if response["result"]:
                self.mState = "1"
                title = response["media"]["title"]
                stream = (
                    self.get_streamlink().streams(url).get("best")
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")
            else:
                self.mState = 0
                self.finish_recording_session(url)


class Bigolive(LiveRecoder):
    async def run(self):
        url = f"https://www.bigo.tv/cn/{self.id}"
        if url not in recording:
            response = (
                await self.request(
                    method="POST",
                    url="https://ta.bigo.tv/official_website/studio/getInternalStudioInfo",
                    params={"siteId": self.id},
                )
            ).json()
            if response["data"]["alive"]:
                self.mState = "1"
                title = response["data"]["roomTopic"]
                stream = HLSStream(
                    session=self.get_streamlink(), url=response["data"]["hls_src"]
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")
            else:
                self.mState = 0
                self.finish_recording_session(url)


class Pixivsketch(LiveRecoder):
    async def run(self):
        url = f"https://sketch.pixiv.net/{self.id}"
        if url not in recording:
            response = (await self.request(method="GET", url=url)).text
            next_data = json.loads(
                re.search(r'<script id="__NEXT_DATA__".*?>(.*?)</script>', response)[1]
            )
            initial_state = json.loads(next_data["props"]["pageProps"]["initialState"])
            if lives := initial_state["live"]["lives"]:
                self.mState = "1"
                live = list(lives.values())[0]
                title = live["name"]
                streams = HLSStream.parse_variant_playlist(
                    session=self.get_streamlink(), url=live["owner"]["hls_movie"]
                )
                stream = list(streams.values())[0]  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")
            else:
                self.mState = 0
                self.finish_recording_session(url)


class Chaturbate(LiveRecoder):
    async def run(self):
        url = f"https://chaturbate.com/{self.id}"
        if url not in recording:
            response = (
                await self.request(
                    method="POST",
                    url="https://chaturbate.com/get_edge_hls_url_ajax/",
                    headers={"X-Requested-With": "XMLHttpRequest"},
                    data={"room_slug": self.id},
                )
            ).json()
            if response["room_status"] == "public":
                self.mState = "1"
                title = self.id
                streams = HLSStream.parse_variant_playlist(
                    session=self.get_streamlink(), url=response["url"]
                )
                stream = list(streams.values())[2]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")
            else:
                self.mState = 0
                self.finish_recording_session(url)


async def run():
    with open("config.json", "r", encoding="utf-8") as f:
        config = json.load(f)
    try:
        transcode_queue = TranscodeQueue.get(config)
        if transcode_queue:
            transcode_queue.recover()
        tasks = []
        for item in config["user"]:
            platform_class = globals()[item["platform"]]
            coro = platform_class(config, item).start()
            tasks.append(asyncio.create_task(coro))
        await asyncio.wait(tasks)
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        logger.warning("用户中断录制，正在关闭直播流")
        TranscodeQueue.shutdown_all()
        for record in recording.copy().values():
            if isinstance(record, subprocess.Popen):
                record.terminate()
                continue
            stream_fd, output = record
            stream_fd.close()
            output.close()


if __name__ == "__main__":
    logger.add(
        sink="logs/log_{time:YYYY-MM-DD}.log",
        rotation="00:00",
        retention="3 days",
        level="INFO",
        encoding="utf-8",
        format="[{time:YYYY-MM-DD HH:mm:ss}][{level}][{name}][{function}:{line}]{message}",
    )
    asyncio.run(run())
