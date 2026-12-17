#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ASMR 自动化识别与 Emby 章节更新脚本。

功能
----
1. 通过画面四角亮度（暗角 / Vignette）检测 ASMR 片段的开始时间；
2. 通过 OCR 识别结语屏 / 致谢屏 / 录播水印，定位 ASMR 的结束时间；
3. 以事务方式覆盖写入 Emby ``Chapters3`` 表，并调用 Emby API 刷新条目。

用法示例
--------
    # 仅识别，不写数据库
    .venv/bin/python asmr_detector.py "/mnt/nfs/SG/record/xxx.mkv" --dry-run

    # 识别并更新 Emby
    .venv/bin/python asmr_detector.py "/mnt/nfs/SG/record/xxx.mkv" --update-emby

依赖：ffmpeg、opencv-python、numpy、rapidocr-onnxruntime（均已在 .venv 中）。
"""

from __future__ import annotations

import argparse
import json
import math
import re
from collections import deque
import logging
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Sequence

import cv2
import numpy as np

# --------------------------------------------------------------------------- #
# 常量配置
# --------------------------------------------------------------------------- #

#: 1 秒对应的 Emby Ticks
TICKS_PER_SECOND = 10_000_000

#: 默认 ffmpeg 路径
DEFAULT_FFMPEG = "/usr/bin/ffmpeg"

#: 暗角判定阈值：四角平均亮度低于该值视为已进入 ASMR
DARK_THRESHOLD = 45.0

#: 四角采样区域边长（像素）
CORNER_SAMPLE_SIZE = 100

#: 采样区域距离画面最边缘的留白（像素），避免压缩伪影干扰
CORNER_INSET = 20

#: 开始时间粗扫步长（秒）
START_COARSE_STEP = 60

#: 结束时间 OCR 扫描的起始偏移：ASMR 至少持续 30 分钟才开始找结语
END_SEARCH_OFFSET = 30 * 60

#: 结束时间粗扫步长（秒）
END_COARSE_STEP = 60

#: 命中关键词后向前回溯/细扫的最大秒数
END_FINE_WINDOW = 60

#: OCR 结果置信度下限
OCR_MIN_SCORE = 0.5

#: OCR 阶段抽帧宽度（缩小可显著降低 OCR 耗时，720 像素下中文识别率极高且速度快 3 倍）
OCR_SCALE_WIDTH = 720

#: OCR 检测模型输入的最长边。默认配置的 limit_type=min 会把小图放大到 736，
#: 宽幅截条会被放大数倍；限制最长边可避免无效放大。
OCR_DET_MAX_SIDE = 640

#: ONNX 推理线程数。本机为低核心数且常有其他负载，单线程反而比默认全核快 3~4 倍。
OCR_NUM_THREADS = 1

#: 判定结束前从片尾向前探测的偏移（秒）。命中任意一点即可启用二分搜索。
END_PROBE_OFFSETS: tuple[int, ...] = (30, 60, 120, 300, 600)

#: 强特征关键词：出现其一即可判定为结语 / 致谢 / 录播阶段
STRONG_KEYWORDS: tuple[str, ...] = (
    "宝宝呀",
    "悄悄告诉你",
    "乖乖睡觉",
    "睡觉觉啦",
    "不见不散",
    "感谢哥哥",
    "下班啦",
    "我的钻粉",
)

#: 弱特征关键词：单独出现可能是常驻贴片，需要至少两个关键词同时命中
WEAK_KEYWORDS: tuple[str, ...] = (
    "开播哦",
    "晚上9点",
    "晚上九点",
    "再一起玩",
    "录播",
)

#: 章节名
CHAPTER_NAMES = ("开播闲聊", "ASMR", "结语 / 录播")

LOGGER = logging.getLogger("asmr_detector")


class DetectionError(RuntimeError):
    """识别流程无法给出可信结果时抛出。"""


class EndNotFound(DetectionError):
    pass

class EmbyError(RuntimeError):
    """与 Emby 数据库 / API 交互失败时抛出。"""


# --------------------------------------------------------------------------- #
# 日志
# --------------------------------------------------------------------------- #


def setup_logging(verbose: bool = False) -> None:
    """初始化日志输出（默认输出到 stderr，避免污染 stdout 的结果行）。"""
    level = logging.DEBUG if verbose else logging.INFO
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(
        logging.Formatter("%(asctime)s [%(levelname)s] %(message)s", "%H:%M:%S")
    )
    LOGGER.handlers.clear()
    LOGGER.addHandler(handler)
    LOGGER.setLevel(level)
    LOGGER.propagate = False


# --------------------------------------------------------------------------- #
# 工具函数
# --------------------------------------------------------------------------- #


def format_hms(seconds: float) -> str:
    """把秒数格式化为 ``HH:MM:SS``。"""
    total = int(round(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def normalize_text(text: str) -> str:
    """归一化 OCR 文本：去掉空白与常见干扰字符，便于关键词匹配。"""
    if not text:
        return ""
    # 中文 OCR 常在字符间插入空格；英文/数字空格保留意义不大
    return "".join(text.split())


# --------------------------------------------------------------------------- #
# 帧提取
# --------------------------------------------------------------------------- #


class FrameExtractor:
    """基于 ffmpeg 的按时间点抽帧器。

    每帧都以独立子进程方式抽取到内存（image2pipe），既不依赖临时文件，
    也避免了长时间打开解码器带来的资源占用。
    """

    def __init__(
        self,
        video_path: str,
        ffmpeg: str = DEFAULT_FFMPEG,
        timeout: float = 120.0,
    ) -> None:
        self.video_path = video_path
        self.ffmpeg = ffmpeg
        self.timeout = timeout
        self._duration: Optional[float] = None
        self._cache: dict[tuple[float, int], np.ndarray] = {}
        self.ocr_cache: dict[int, tuple[bool, list[str], str]] = {}

    # -- 元信息 ---------------------------------------------------------- #

    def probe_duration(self) -> float:
        """返回视频总时长（秒）；探测失败时返回 0。"""
        if self._duration is not None:
            return self._duration

        ffprobe = shutil.which("ffprobe")
        if ffprobe:
            cmd = [
                ffprobe,
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                self.video_path,
            ]
            try:
                proc = subprocess.run(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=self.timeout,
                    text=True,
                    errors="replace",
                )
                val = float(proc.stdout.strip())
                if val > 0:
                    self._duration = val
                    return self._duration
            except (OSError, subprocess.SubprocessError, ValueError) as exc:
                LOGGER.debug("ffprobe 探测时长失败：%s", exc)

        cmd = [
            self.ffmpeg,
            "-hide_banner",
            "-i",
            self.video_path,
        ]
        try:
            proc = subprocess.run(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=self.timeout,
                text=True,
                errors="replace",
            )
            # ffmpeg 无输出文件时会以非 0 退出，但 stderr 中含 Duration 信息
            for line in proc.stderr.splitlines():
                line = line.strip()
                if line.startswith("Duration:"):
                    stamp = line.split("Duration:", 1)[1].split(",", 1)[0].strip()
                    hours, minutes, secs = stamp.split(":")
                    self._duration = (
                        int(hours) * 3600 + int(minutes) * 60 + float(secs)
                    )
                    break
        except (OSError, subprocess.SubprocessError, ValueError) as exc:
            LOGGER.warning("探测视频时长失败：%s", exc)

        if self._duration is None:
            LOGGER.warning("无法获取视频时长，扫描范围将依赖文件信息")
            self._duration = 0.0
        return self._duration

    # -- 抽帧 ------------------------------------------------------------ #

    def get_frame(self, seconds: float, scale_width: int = 0) -> Optional[np.ndarray]:
        """默认抽取灰度缩略图，指定宽度时为 OCR 输出 BGR。"""
        if seconds < 0:
            return None

        cache_key = (round(float(seconds), 1), scale_width)
        if cache_key in self._cache:
            return self._cache[cache_key]

        cmd = [
            self.ffmpeg,
            "-hide_banner",
            "-loglevel",
            "error",
            "-nostdin",
            "-ss",
            f"{seconds:.3f}",
            "-i",
            self.video_path,
            "-frames:v",
            "1",
            "-an",
            "-sn",
            "-dn",
        ]
        width = scale_width or 384
        pixel_format = "bgr24" if scale_width else "gray"
        cmd += ["-vf", f"scale={width}:-2", "-f", "rawvideo", "-pix_fmt", pixel_format, "-"]

        try:
            proc = subprocess.run(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=self.timeout,
                check=False,
            )
        except subprocess.TimeoutExpired:
            LOGGER.warning("抽帧超时：t=%.1fs", seconds)
            return None
        except OSError as exc:
            LOGGER.error("调用 ffmpeg 失败：%s", exc)
            return None

        if not proc.stdout:
            LOGGER.debug("t=%.1fs 未取到画面（可能超出文件末尾）", seconds)
            return None

        buffer = np.frombuffer(proc.stdout, dtype=np.uint8)
        channels = 3 if scale_width else 1
        if buffer.size % (width * channels):
            return None
        frame = buffer.reshape(-1, width, channels) if scale_width else buffer.reshape(-1, width)
        if len(self._cache) >= 8:
            self._cache.pop(next(iter(self._cache)))
        self._cache[cache_key] = frame
        return frame


# --------------------------------------------------------------------------- #
# 暗角（开始时间）检测
# --------------------------------------------------------------------------- #


def corner_brightness(frame: np.ndarray) -> float:
    """计算画面四角采样区域的平均灰度亮度。

    四个采样区域各取 ``CORNER_SAMPLE_SIZE`` 见方，并向内偏移
    ``CORNER_INSET`` 像素，避开画面最外缘的编码噪声与黑边。
    """
    gray = (
        cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        if frame.ndim == 3
        else frame
    )
    height, width = gray.shape[:2]

    scale = width / 1920
    inset = min(round(CORNER_INSET * scale), min(width, height) // 10)
    size = min(max(1, round(CORNER_SAMPLE_SIZE * scale)), min(width, height) // 2)

    regions = (
        gray[inset : inset + size, inset : inset + size],
        gray[inset : inset + size, width - inset - size : width - inset],
        gray[height - inset - size : height - inset, inset : inset + size],
        gray[
            height - inset - size : height - inset,
            width - inset - size : width - inset,
        ],
    )
    values = [float(r.mean()) for r in regions if r.size > 0]
    if not values:
        return 0.0
    return sum(values) / len(values)


@dataclass
class DetectionResult:
    """识别结果（供外部导入本模块时复用）。"""

    start_sec: int
    end_sec: int

    @property
    def duration_sec(self) -> int:
        return max(0, self.end_sec - self.start_sec)


def detect_start(
    extractor: FrameExtractor,
    duration: float,
    threshold: float = DARK_THRESHOLD,
    coarse_step: int = START_COARSE_STEP,
) -> int:
    """检测 ASMR 开始时间（画面四角首次变暗的秒数）。

    策略：
      1. 以 ``coarse_step`` 秒为步长粗扫，首次低于阈值后用下一个采样点确认
         （避免片头偶发的黑场 / 转场造成误判）；
      2. 在上一个采样点与命中点之间二分定位。
    """
    total = duration if duration > 0 else float("inf")
    LOGGER.info("开始检测 ASMR 起点：粗扫步长 %ds，暗角阈值 %.1f", coarse_step, threshold)

    coarse_hit: Optional[int] = None
    t = 0.0
    while t < total:
        frame = extractor.get_frame(t)
        if frame is not None:
            avg = corner_brightness(frame)
            LOGGER.debug("t=%6.0fs corner_avg=%.1f", t, avg)
            if avg < threshold:
                # 用后续一个采样点做持续性确认
                confirm_t = t + coarse_step
                confirmed = True
                if confirm_t < total:
                    confirm_frame = extractor.get_frame(confirm_t)
                    if confirm_frame is not None:
                        confirm_avg = corner_brightness(confirm_frame)
                        confirmed = confirm_avg < threshold
                        LOGGER.debug(
                            "t=%.0fs 疑似暗角（%.1f），确认点 t=%.0fs 亮度 %.1f -> %s",
                            t,
                            avg,
                            confirm_t,
                            confirm_avg,
                            "通过" if confirmed else "否",
                        )
                if confirmed:
                    coarse_hit = int(t)
                    break
        t += coarse_step
        if t > 24 * 3600:  # 防御性上限，避免异常文件无限扫描
            break

    if coarse_hit is None:
        raise DetectionError(
            f"未能在全片中找到暗角画面（corner_avg < {threshold}），"
            "请确认样本是否为 ASMR 录像或调整阈值"
        )

    # 精扫：在 [coarse_hit - coarse_step, coarse_hit] 内二分精扫至秒级
    low = max(0, coarse_hit - coarse_step)
    high = coarse_hit
    LOGGER.info("粗扫命中 t=%ds，在 %ds ~ %ds 之间二分精扫至秒级", coarse_hit, low, high)

    while high - low > 1:
        mid = (low + high) // 2
        frame = extractor.get_frame(mid)
        if frame is None:
            low += 1
            continue
        avg = corner_brightness(frame)
        LOGGER.debug("起点二分精扫 mid=%ds -> corner_avg=%.1f", mid, avg)
        if avg < threshold:
            high = mid
        else:
            low = mid

    precise = high
    prev_frame = extractor.get_frame(low)
    prev_avg = corner_brightness(prev_frame) if prev_frame is not None else -1.0
    precise_frame = extractor.get_frame(precise)
    precise_avg = corner_brightness(precise_frame) if precise_frame is not None else -1.0

    LOGGER.info(
        "起点精确定位完成：前一秒 t=%ds(亮度 %.1f) -> 起点 t=%ds(亮度 %.1f < %.1f)",
        low,
        prev_avg,
        precise,
        precise_avg,
        threshold,
    )
    LOGGER.info("ASMR 起点：%ds（%s）", precise, format_hms(precise))
    return precise


# --------------------------------------------------------------------------- #
# OCR（结束时间）检测
# --------------------------------------------------------------------------- #


class OcrEngine:
    """rapidocr_onnxruntime 的薄封装（延迟初始化，避免无谓的模型加载）。"""

    def __init__(self, min_score: float = OCR_MIN_SCORE) -> None:
        self.min_score = min_score
        self._engine = None

    def _ensure_engine(self):
        if self._engine is None:
            try:
                from rapidocr_onnxruntime import RapidOCR
            except ImportError as exc:  # pragma: no cover - 环境问题
                raise DetectionError(
                    "缺少 rapidocr-onnxruntime，请先安装："
                    "uv pip install rapidocr-onnxruntime"
                ) from exc
            LOGGER.info(
                "初始化 OCR 引擎（首次加载模型，请稍候；最长边 %d，线程 %d）",
                OCR_DET_MAX_SIDE,
                OCR_NUM_THREADS,
            )
            self._engine = RapidOCR(
                det_limit_type="max",
                det_limit_side_len=OCR_DET_MAX_SIDE,
                intra_op_num_threads=OCR_NUM_THREADS,
                inter_op_num_threads=OCR_NUM_THREADS,
            )
        return self._engine

    def read(self, frame: np.ndarray) -> str:
        """识别一帧中的全部文字，返回以换行拼接的文本。"""
        engine = self._ensure_engine()
        try:
            result, _elapse = engine(frame)
        except Exception as exc:
            raise DetectionError(f"OCR 识别失败：{exc}") from exc
        if not result:
            return ""

        lines: list[str] = []
        for item in result:
            # rapidocr 的返回结构为 [box, text, score]
            try:
                text, score = item[1], float(item[2])
            except (IndexError, TypeError, ValueError):
                continue
            if score >= self.min_score and text:
                lines.append(str(text))
        return "\n".join(lines)


def match_keywords(text: str) -> tuple[list[str], bool]:
    """判断 OCR 文本是否属于结语 / 致谢 / 录播阶段。

    返回 ``(命中的关键词列表, 是否判定为命中)``。
    强关键词出现任意一个即可；弱关键词（多为常驻贴片文案）需要至少两个
    关键词同时出现，以降低误报。
    """
    normalized = normalize_text(text)
    if not normalized:
        return [], False

    strong_hits = [kw for kw in STRONG_KEYWORDS if kw in normalized]
    weak_hits = [kw for kw in WEAK_KEYWORDS if kw in normalized]
    hits = strong_hits + weak_hits
    matched = bool(strong_hits) or len(hits) >= 2
    return hits, matched


def _ocr_is_end_frame(ocr: OcrEngine, extractor: FrameExtractor, seconds: int) -> tuple[bool, list[str], str]:
    """抽取并识别指定秒，返回 (是否命中, 关键词, 原始文本)。"""
    if seconds in extractor.ocr_cache:
        return extractor.ocr_cache[seconds]

    frame = extractor.get_frame(seconds, scale_width=OCR_SCALE_WIDTH)
    if frame is None:
        return False, [], ""

    # 1. 快速黑场检测（致谢星空屏）
    if frame.mean() < 12.0:
        LOGGER.debug("t=%ds 判定为黑场/星空致谢屏（均值 %.1f）", seconds, frame.mean())
        res = (True, ["黑场/致谢屏"], "(dark screen)")
        extractor.ocr_cache[seconds] = res
        return res

    # 字幕区较小，未命中再识别全图。
    for region in (frame[int(frame.shape[0] * .7):], frame):
        text = ocr.read(region)
        hits, matched = match_keywords(text)
        if matched:
            break
    res = (matched, hits, text)
    extractor.ocr_cache[seconds] = res
    return res


def detect_end(
    extractor: FrameExtractor,
    start_sec: int,
    duration: float,
    ocr: Optional[OcrEngine] = None,
    search_offset: int = END_SEARCH_OFFSET,
    coarse_step: int = END_COARSE_STEP,
    fine_window: int = END_FINE_WINDOW,
) -> int:
    """检测 ASMR 结束时间（结语屏首次出现的秒数）。

    策略：
      1. 若视频末尾已是录播/结语状态，使用二分搜索将范围迅速缩至 10 秒内；
      2. 否则按 coarse_step 粗扫向前探测；
      3. 在精细候选区间内逐秒细扫并做持续性确认，精准定位到首个秒数。
    """
    ocr = ocr or OcrEngine()
    total = duration if duration > 0 else 0.0

    search_from = start_sec + search_offset
    if total and search_from >= total:
        search_from = start_sec + min(300, int((total - start_sec) / 3))

    LOGGER.info(
        "开始检测 ASMR 终点：从 %ds（%s）起寻找结语/录播",
        search_from,
        format_hms(search_from),
    )

    # 尝试二分搜索：先探测视频末尾是否已进入录播/结语状态
    use_binary = False
    hit: Optional[int] = None
    last_negative = search_from - coarse_step

    if total > search_from + 60:
        # 片尾可能因黑场、转场或广告遮罩导致单点漏检，向前多探几个点。
        for offset in END_PROBE_OFFSETS:
            end_test_point = int(total - offset)
            if end_test_point <= search_from:
                continue
            end_matched, end_hits, _ = _ocr_is_end_frame(ocr, extractor, end_test_point)
            if not end_matched:
                LOGGER.debug(
                    "片尾前 %ds（t=%ds）未检测到结语/录播，继续向前探测",
                    offset,
                    end_test_point,
                )
                continue

            LOGGER.info(
                "视频末端（%ds，片尾前 %ds）检测到结语/录播（%s），启用二分搜索加速",
                end_test_point,
                offset,
                "、".join(end_hits),
            )
            use_binary = True
            low = search_from
            high = end_test_point
            step_cnt = 0
            while high - low > 10:
                step_cnt += 1
                mid = (low + high) // 2
                matched, hits, _ = _ocr_is_end_frame(ocr, extractor, mid)
                LOGGER.debug(
                    "二分第 %d 步：mid=%ds（%s）-> %s",
                    step_cnt,
                    mid,
                    format_hms(mid),
                    "命中 " + "、".join(hits) if matched else "未命中",
                )
                if matched:
                    high = mid
                else:
                    low = mid
            last_negative = low
            hit = high
            LOGGER.info("二分搜索完成（共 %d 步），锁定区间 [%ds, %ds]", step_cnt, low, high)
            break
        else:
            LOGGER.info("片尾各探测点均未命中结语/录播，回退到逐段粗扫")

    if not use_binary:
        LOGGER.info("采用线性粗扫：步长 %ds", coarse_step)
        t = search_from
        while (not total) or t < total:
            matched, hits, _text = _ocr_is_end_frame(ocr, extractor, t)
            if matched:
                LOGGER.info("t=%ds 命中结语关键词：%s", t, "、".join(hits))
                hit = t
                break
            last_negative = t
            t += coarse_step
            if not total and t > 24 * 3600:
                break

    if hit is None:
        raise EndNotFound("未能识别结语画面")

    # 细扫：在 [last_negative, hit] 内二分定位到秒级
    b_low = max(start_sec + 1, last_negative)
    b_high = hit
    LOGGER.info("在 %ds ~ %ds 之间二分精扫至秒级", b_low, b_high)

    last_text = ""
    while b_high - b_low > 1:
        mid = (b_low + b_high) // 2
        matched, hits, text = _ocr_is_end_frame(ocr, extractor, mid)
        LOGGER.debug("终点二分精扫 mid=%ds -> %s", mid, "命中 " + "、".join(hits) if matched else "未命中")
        if matched:
            b_high = mid
            last_text = text
        else:
            b_low = mid

    candidate = b_high
    LOGGER.info("终点锁定：t=%ds(未命中) -> 终点 t=%ds(首次命中)", b_low, candidate)

    # 持续性确认：结束画面出现后会一直持续到录播重播，向后确认 2 秒
    confirm_ok = True
    for offset in (1, 2):
        matched, _hits, _text = _ocr_is_end_frame(ocr, extractor, candidate + offset)
        if not matched:
            confirm_ok = False
            LOGGER.warning("t=%ds 持续性确认失败，结果可能偏早", candidate + offset)
            break

    if not confirm_ok:
        # 回退：从候选点向后找第一个「连续 3 秒均命中」的位置
        for sec in range(candidate, candidate + fine_window + 1):
            ok = True
            for offset in range(3):
                matched, _hits, _text = _ocr_is_end_frame(ocr, extractor, sec + offset)
                if not matched:
                    ok = False
                    break
            if ok:
                candidate = sec
                break
        else:
            raise DetectionError("未能确认持续的结语画面")
    if last_text:
        LOGGER.debug("细扫阶段最后一次 OCR 文本：%s", last_text.replace("\n", " | "))

    LOGGER.info("ASMR 终点：%ds（%s）", candidate, format_hms(candidate))
    return candidate


# --------------------------------------------------------------------------- #
# Emby 数据库
# --------------------------------------------------------------------------- #


def find_item_id(conn: sqlite3.Connection, video_path: str) -> tuple[Optional[object], Optional[str]]:
    """在 MediaItems 中定位视频条目，返回 ``(ItemId, 数据库中的 Path)``。"""
    normalized = os.path.normpath(video_path)
    candidates = [
        normalized,
        normalized.replace("/", "\\"),
        video_path,
    ]

    for candidate in candidates:
        row = conn.execute(
            "SELECT Id, Path FROM MediaItems WHERE Path = ? LIMIT 1", (candidate,)
        ).fetchone()
        if row:
            return row[0], row[1]

    # 回退：按文件名模糊匹配（Emby 的路径可能做了符号链接/大小写规范化）
    basename = os.path.basename(normalized)
    row = conn.execute(
        "SELECT Id, Path FROM MediaItems WHERE Path LIKE ? LIMIT 1",
        (f"%{basename}%",),
    ).fetchone()
    if row:
        LOGGER.warning(
            "未找到完全匹配的路径，按文件名匹配到：%s",
            row[1],
        )
        return row[0], row[1]

    # 再回退：去掉扩展名后匹配
    stem = os.path.splitext(basename)[0]
    row = conn.execute(
        "SELECT Id, Path FROM MediaItems WHERE Path LIKE ? LIMIT 1",
        (f"%{stem}%",),
    ).fetchone()
    if row:
        LOGGER.warning("按文件名主干匹配到：%s", row[1])
        return row[0], row[1]

    return None, None


def extract_chapter_thumbnail(
    video_path: str,
    sec: int,
    target_path: Path,
    ffmpeg: str = DEFAULT_FFMPEG,
) -> bool:
    """从指定秒数提取单帧作为章节缩略图保存到目标路径。"""
    target_path.parent.mkdir(parents=True, exist_ok=True)
    if target_path.exists() and target_path.stat().st_size > 0:
        return True
    cmd = [
        ffmpeg,
        "-hide_banner",
        "-loglevel",
        "error",
        "-nostdin",
        "-ss",
        str(sec),
        "-i",
        video_path,
        "-frames:v",
        "1",
        "-q:v",
        "2",
        str(target_path),
        "-y",
    ]
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=15,
        )
        return proc.returncode == 0 and target_path.exists() and target_path.stat().st_size > 0
    except Exception as exc:
        LOGGER.warning("抽取章节缩略图失败（t=%ds）：%s", sec, exc)
        return False


def scan_pcm(blocks, start_sec: int):
    """16 kHz 双声道，20 ms 峰值、200 ms RMS；只留最近 30 秒背景。"""
    history = deque(maxlen=150)
    intro, events = [], []
    carry = np.empty((0, 2), dtype="<i2")
    tick = 0
    baseline = np.full(2, -45.0)
    for block in blocks:
        data = np.concatenate((carry, block))
        n = len(data) // 3200 * 3200
        carry = data[n:].copy()
        if not n:
            continue
        frames = data[:n].astype(np.float32).reshape(-1, 10, 320, 2) / 32768
        power = np.mean(frames ** 2, axis=2)
        levels = 10 * np.log10(power.mean(axis=1) + 1e-10)
        peaks = 20 * np.log10(np.abs(frames).max(axis=2) + 1e-6)
        short = 10 * np.log10(power + 1e-10)
        for rms, peak, level in zip(levels, peaks, short):
            t = start_sec + tick / 5
            if tick < 3000:
                intro.append(float(rms.max()))
            if tick % 5 == 0 and history:
                baseline = np.maximum(-45, np.median(np.asarray(history), axis=0))
            # 双耳分别与各自背景比较，绝对阈值避免静音恢复误报。
            loud = (rms >= -21) & (rms - baseline >= 12)
            impulse = (peak >= -6) & (level - baseline >= 18)
            hit = np.flatnonzero((impulse | (loud & (level - baseline >= 9))).any(axis=1))
            if hit.size and tick >= 5:
                begin = t + int(hit[0]) / 50
                finish = t + (int(hit[-1]) + 1) / 50
                events.append((begin, finish, float(peak.max())))
            else:
                # 爆音本身不要进入背景，否则长异常会被提前标为恢复。
                history.append(rms)
            tick += 1
    # 仅在音量明显下降且持续 15 秒时增加正式开始章节。
    onset = None
    windows = np.asarray(intro[:len(intro) // 25 * 25]).reshape(-1, 25)
    if len(windows) >= 5:
        db = np.median(windows, axis=1)
        for i in range(2, len(db) - 2):
            after = db[i:i + 3]
            if min(after) > -65 and max(after) < -28 and max(after) < min(db[i - 2:i]) - 7:
                onset = start_sec + 5 * i
                break
    merged = []
    for begin, finish, peak_db in events:
        if merged and begin - merged[-1][1] <= 3:
            left, _, hits = merged[-1]
            hits.append((begin, finish, peak_db))
            merged[-1] = (left, finish, hits)
        else:
            merged.append((begin, finish, [(begin, finish, peak_db)]))
    bursts = []
    for begin, finish, hits in merged:
        # 连续、等间隔、强度相近的短敲击降权；接近削波的峰值仍提醒。
        if len(hits) >= 5 and all(b - a < 0.1 and peak < -2 for a, b, peak in hits):
            times, _, peaks_db = zip(*hits)
            if np.std(np.diff(times)) < 0.05 and np.ptp(peaks_db) < 3:
                continue
        bursts.append((begin, finish))
    return onset, bursts


def analyze_audio(video_path, start, end, ffmpeg):
    cmd = [ffmpeg, "-nostdin", "-v", "error", "-ss", str(start), "-i", video_path,
           "-t", str(end - start), "-map", "0:a:0", "-vn", "-ac", "2", "-ar", "16000",
           "-af", "aresample=async=1:first_pts=0", "-f", "s16le", "-"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as proc:
        stream = proc.stdout
        assert stream is not None
        blocks = (np.frombuffer(b, dtype="<i2").reshape(-1, 2)
                  for b in iter(lambda: stream.read(64000), b""))
        result = scan_pcm(blocks, start)
        if proc.wait():
            raise DetectionError("音频解码失败，未更新章节")
        return result


def chapter_plan(start, end, onset, events, open_end=False):
    points = {0: CHAPTER_NAMES[0], start: "ASMR 准备" if onset else "ASMR"}
    if onset:
        points[onset] = "ASMR 正式开始"
    if not open_end:
        points[end] = CHAPTER_NAMES[2]
    # 提前预警区间重叠时只设置一次恢复点。
    resume = None
    for begin, finish in events:
        warning = max(start, math.floor(begin) - 5)
        if resume is None or warning > resume:
            if resume is not None and resume < end:
                points.setdefault(resume, "ASMR 恢复")
            points[warning] = "⚠ 疑似爆音" if warning != start else "ASMR · ⚠ 疑似爆音"
        resume = math.floor(round(finish, 3)) + 1
    if resume is not None and resume < end:
        points.setdefault(resume, "ASMR 恢复")
    return sorted(points.items())


def update_emby_chapters(
    video_path: str,
    start_sec: int,
    end_sec: int,
    db_path: str,
    plan: list[tuple[int, str]],
    ffmpeg: str = DEFAULT_FFMPEG,
) -> object:
    """覆盖写入 Emby 的 Chapters3 章节数据，生成各章节缩略图，并返回 ItemId。"""
    if not os.path.exists(db_path):
        raise EmbyError(f"Emby 数据库不存在：{db_path}")
    if end_sec <= start_sec:
        raise EmbyError(f"终点（{end_sec}s）必须晚于起点（{start_sec}s）")

    LOGGER.info("连接 Emby 数据库：%s", db_path)
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        conn.execute("PRAGMA busy_timeout = 30000")
        item_id, db_path_value = find_item_id(conn, video_path)
        if item_id is None:
            raise EmbyError(
                f"Emby 媒体库中找不到该视频：{video_path}\n"
                "请确认文件已被 Emby 扫描入库，或检查 --emby-db 路径"
            )
        LOGGER.info("匹配到 Emby 条目：ItemId=%s, Path=%s", item_id, db_path_value)

        # 查询条目元信息以定位 Emby 章节缩略图存储目录
        row_meta = conn.execute(
            "SELECT guid, DateModified FROM MediaItems WHERE Id = ?",
            (item_id,),
        ).fetchone()

        chap_dir: Optional[Path] = None
        db_chap_prefix: Optional[str] = None
        date_mod = 0
        if row_meta and row_meta[0]:
            try:
                import uuid
                u_hex = uuid.UUID(bytes_le=row_meta[0]).hex
                date_mod = row_meta[1] or int(time.time())
                metadata_dir = Path(db_path).resolve().parent.parent / "metadata"
                chap_dir = metadata_dir / "library" / u_hex[:2] / u_hex / "chapters"
                db_chap_prefix = f"%MetadataPath%/library/{u_hex[:2]}/{u_hex}/chapters"
            except Exception as exc:
                LOGGER.warning("解析 Emby 元数据缩略图路径失败：%s", exc)

        raw_chapters = [(i, sec * TICKS_PER_SECOND, name, sec)
                        for i, (sec, name) in enumerate(plan)]
        now_ts = int(time.time())
        chapters_to_insert = []
        LOGGER.info("准备章节与缩略图（共 %d 个章节）：", len(raw_chapters))
        for index, ticks, name, sec in raw_chapters:
            img_db_path: Optional[str] = None
            if chap_dir and db_chap_prefix:
                img_name = f"{date_mod}_{ticks}.jpg"
                real_img_file = chap_dir / img_name
                if extract_chapter_thumbnail(video_path, sec, real_img_file, ffmpeg=ffmpeg):
                    img_db_path = f"{db_chap_prefix}/{img_name}"
                    LOGGER.info("  [%d] %-20s 缩略图已就绪：%s", index, name, real_img_file.name)
                else:
                    LOGGER.warning("  [%d] %-20s 缩略图提取失败", index, name)

            LOGGER.info(
                "  [%d] %-20s ticks=%d（%s）",
                index,
                name,
                ticks,
                format_hms(ticks / TICKS_PER_SECOND),
            )
            chapters_to_insert.append((
                item_id,
                index,
                ticks,
                name,
                img_db_path,
                now_ts if img_db_path else None,
            ))

        with conn:  # 自动 BEGIN / COMMIT，异常时自动 ROLLBACK
            conn.execute("DELETE FROM Chapters3 WHERE ItemId = ?", (item_id,))
            conn.executemany(
                "INSERT INTO Chapters3 "
                "(ItemId, ChapterIndex, StartPositionTicks, Name, ImagePath, "
                " ImageDateModified, MarkerType) "
                "VALUES (?, ?, ?, ?, ?, ?, 0)",
                chapters_to_insert,
            )

        saved = conn.execute(
            "SELECT ChapterIndex, StartPositionTicks, Name, ImagePath FROM Chapters3 "
            "WHERE ItemId = ? ORDER BY ChapterIndex",
            (item_id,),
        ).fetchall()
        LOGGER.info("数据库写入完成，当前章节数：%d", len(saved))
        if len(saved) != len(chapters_to_insert):
            raise EmbyError(f"章节写入校验失败，期望 {len(chapters_to_insert)} 条，实际 {len(saved)} 条")
        return item_id
    finally:
        conn.close()


def refresh_emby_item(item_id: object, base_url: str, token: str, timeout: float = 20.0) -> bool:
    """调用 Emby API 让指定条目重新读取元数据（含章节）。"""
    url = f"{base_url.rstrip('/')}/emby/Items/{item_id}/Refresh?Recursive=false"
    request = urllib.request.Request(
        url,
        data=b"",
        method="POST",
        headers={
            "X-Emby-Token": token,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    LOGGER.info("请求 Emby 刷新：POST %s", url)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            LOGGER.info("Emby 刷新成功：HTTP %s", response.status)
            return True
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "replace")[:500]
        LOGGER.error("Emby 刷新失败：HTTP %s %s", exc.code, body)
    except urllib.error.URLError as exc:
        LOGGER.error("无法连接 Emby（%s）：%s", base_url, exc.reason)
    except (TimeoutError, OSError) as exc:
        LOGGER.error("Emby 刷新请求异常：%s", exc)
    return False


def query_chapters(db_path: str, item_id: object) -> list[tuple]:
    """读取指定条目的章节，用于命令行回显。"""
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        return conn.execute(
            "SELECT ChapterIndex, StartPositionTicks, Name, ImagePath FROM Chapters3 "
            "WHERE ItemId = ? ORDER BY ChapterIndex",
            (item_id,),
        ).fetchall()
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# 命令行
# --------------------------------------------------------------------------- #


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="识别录播中的 ASMR 片段并更新 Emby 章节标记",

    )
    parser.add_argument("video", help="视频文件路径")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="只输出识别结果，不修改数据库（默认行为）",
    )
    parser.add_argument(
        "--update-emby",
        action="store_true",
        help="实际更新 Emby 的 Chapters3 表并触发刷新",
    )
    parser.add_argument(
        "--emby-db",
        default="/root/.config/emby/data/library.db",
        help="Emby 数据库路径",
    )
    parser.add_argument(
        "--emby-url",
        default=os.getenv("EMBY_URL"),
        help="Emby HTTP 地址（覆盖 EMBY_URL）",
    )
    parser.add_argument(
        "--emby-token",
        default=os.getenv("EMBY_TOKEN"),
        help="Emby 管理员 API Token（覆盖 EMBY_TOKEN）",
    )
    parser.add_argument(
        "--ffmpeg",
        default=DEFAULT_FFMPEG,
        help="ffmpeg 可执行文件路径",
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=DARK_THRESHOLD,
        help="暗角判定阈值（四角平均亮度）",
    )
    parser.add_argument(
        "--start-step",
        type=int,
        default=START_COARSE_STEP,
        help="起点粗扫步长（秒）",
    )
    parser.add_argument(
        "--end-step",
        type=int,
        default=END_COARSE_STEP,
        help="终点 OCR 粗扫步长（秒）",
    )
    parser.add_argument(
        "--end-offset",
        type=int,
        default=END_SEARCH_OFFSET,
        help="从 ASMR 起点后多少秒开始寻找结语",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        help="输出调试日志",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    setup_logging(args.verbose)

    if args.dry_run and args.update_emby:
        parser.error("--dry-run 与 --update-emby 不能同时使用")
    if args.update_emby and (not args.emby_url or not args.emby_token):
        parser.error("请设置 EMBY_URL 和 EMBY_TOKEN，或指定 --emby-url 和 --emby-token")

    video_path = os.path.abspath(args.video)
    if not os.path.isfile(video_path):
        LOGGER.error("视频文件不存在：%s", video_path)
        return 2
    if not os.access(video_path, os.R_OK):
        LOGGER.error("视频文件不可读：%s", video_path)
        return 2
    if not os.path.isfile(args.ffmpeg) and shutil.which(args.ffmpeg) is None:
        LOGGER.error("找不到 ffmpeg：%s", args.ffmpeg)
        return 2

    LOGGER.info("视频：%s", video_path)
    extractor = FrameExtractor(video_path, ffmpeg=args.ffmpeg)
    duration = extractor.probe_duration()
    if duration:
        LOGGER.info("时长：%s（%.0f 秒）", format_hms(duration), duration)

    started = time.monotonic()
    if min(args.start_step, args.end_step) <= 0 or args.end_offset < 0:
        LOGGER.error("扫描步长需为正，偏移不得为负")
        return 2
    open_end = False
    try:
        start_sec = detect_start(
            extractor,
            duration,
            threshold=args.threshold,
            coarse_step=args.start_step,
        )
        end_sec = detect_end(
            extractor,
            start_sec,
            duration,
            search_offset=args.end_offset,
            coarse_step=args.end_step,
        )
    except EndNotFound as exc:
        if not duration or not re.search(r" - Part \d+$", Path(video_path).stem):
            LOGGER.error("%s", exc)
            return 1
        open_end = True
        end_sec = int(duration)
        LOGGER.info("分段未检测到结语，分析至本段末尾，不写入结语章节")
    except DetectionError as exc:
        LOGGER.warning("ASMR 片段未识别成功：%s。放弃覆盖，Emby 原章节信息保持不变。", exc)
        return 1
    except KeyboardInterrupt:
        LOGGER.warning("用户中断，未修改 Emby 数据")
        return 130

    elapsed = time.monotonic() - started
    if end_sec <= start_sec:
        LOGGER.warning(
            "识别结果异常（起点 %ds >= 终点 %ds，可能录像不完整），放弃覆盖，Emby 原章节信息保持不变。",
            start_sec,
            end_sec,
        )
        return 1

    # 结果固定输出到 stdout，便于外部程序解析
    print("=" * 64)
    print(f"文件      : {video_path}")
    print(f"ASMR 开始 : {start_sec}s（{format_hms(start_sec)}）")
    print(f"ASMR 结束 : {end_sec}s（{format_hms(end_sec)}）")
    print(f"ASMR 时长 : {format_hms(end_sec - start_sec)}")
    print(f"识别耗时  : {elapsed:.1f}s")
    print("=" * 64)

    try:
        onset, events = analyze_audio(video_path, start_sec, end_sec, args.ffmpeg)
    except (DetectionError, OSError) as exc:
        LOGGER.error("%s", exc)
        return 1
    plan = chapter_plan(start_sec, end_sec, onset, events, open_end)
    for sec, name in plan:
        print(f"{format_hms(sec)} {name}")
    print("ASMR_RESULT=" + json.dumps({
        "start_sec": start_sec, "end_sec": end_sec, "open_end": open_end,
        "onset": onset, "events": events, "chapters": plan,
    }, ensure_ascii=False))
    if not args.update_emby:
        LOGGER.info("dry-run 模式：未修改 Emby 数据库")
        return 0

    try:
        item_id = update_emby_chapters(
            video_path,
            start_sec,
            end_sec,
            args.emby_db,
            plan,
            ffmpeg=args.ffmpeg,
        )
    except EmbyError as exc:
        LOGGER.error("更新 Emby 失败：%s", exc)
        return 1
    except sqlite3.Error as exc:
        LOGGER.error("数据库操作失败：%s", exc)
        return 1

    print("\n已写入的章节：")
    try:
        for index, ticks, name, img in query_chapters(args.emby_db, item_id):
            print(
                f"  [{index}] {name}: {ticks} ticks（{format_hms(ticks / TICKS_PER_SECOND)}）"
                f"{' [封面: ' + os.path.basename(img) + ']' if img else ''}"
            )
    except sqlite3.Error as exc:
        LOGGER.warning("回读章节失败：%s", exc)

    if not refresh_emby_item(item_id, args.emby_url, args.emby_token):
        LOGGER.warning("章节已写入数据库，但 Emby 刷新请求失败，请手动刷新媒体库")
        return 1

    LOGGER.info("完成：Emby 章节已更新")
    return 0


if __name__ == "__main__":
    sys.exit(main())
