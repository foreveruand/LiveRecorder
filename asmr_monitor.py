#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ASMR 录播文件自动监控与 Emby 章节更新服务。

功能：
1. 定期扫描录播目录（默认 /mnt/nfs/SG/record），检测“尤优Baby”等指定主播的新增录播文件；
2. 确认录制与转码完成（文件大小稳定、无正在录制的分段临时目录）；
3. 确保 Emby 已入库该条目，随后调用 asmr_detector 自动识别起止时间并覆盖章节标记；
4. 容错保障：若文件不完整或识别未成功，绝不修改 Emby 章节，保留原样；
5. 记录处理历史，避免重复处理。
"""

from __future__ import annotations

import argparse
import glob
import json
import logging
import os
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Optional

LOGGER = logging.getLogger("asmr_monitor")


def setup_logging(verbose: bool = False, log_file: Optional[str] = None) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    formatter = logging.Formatter(
        "%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if log_file:
        os.makedirs(os.path.dirname(os.path.abspath(log_file)), exist_ok=True)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        handlers.append(file_handler)

    logging.basicConfig(level=level, handlers=handlers, force=True)


class StateManager:
    """持久化记录已处理过的文件状态，避免重复扫描。"""

    def __init__(self, state_path: str) -> None:
        self.state_path = state_path
        self._data: dict[str, dict] = {}
        self._load()

    def _load(self) -> None:
        if os.path.isfile(self.state_path):
            try:
                with open(self.state_path, "r", encoding="utf-8") as f:
                    self._data = json.load(f)
            except Exception as exc:
                LOGGER.warning("加载状态文件失败：%s，将使用空状态", exc)
                self._data = {}

    def _save(self) -> None:
        tmp = f"{self.state_path}.tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self._data, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self.state_path)
        except Exception as exc:
            LOGGER.error("保存状态文件失败：%s", exc)

    def is_processed(self, filepath: str) -> bool:
        basename = os.path.basename(filepath)
        item = self._data.get(basename)
        if not item:
            return False
        status = item.get("status")
        return status in ("success", "skipped_incomplete", "ignored")

    def get_attempts(self, filepath: str) -> int:
        basename = os.path.basename(filepath)
        item = self._data.get(basename)
        return item.get("attempts", 0) if item else 0

    def mark_success(self, filepath: str, start_sec: int, end_sec: int) -> None:
        basename = os.path.basename(filepath)
        self._data[basename] = {
            "status": "success",
            "start_sec": start_sec,
            "end_sec": end_sec,
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        self._save()

    def mark_failed(self, filepath: str, reason: str, max_retries: int = 3) -> None:
        basename = os.path.basename(filepath)
        prev = self._data.get(basename, {})
        attempts = prev.get("attempts", 0) + 1
        status = "failed" if attempts < max_retries else "skipped_incomplete"
        self._data[basename] = {
            "status": status,
            "attempts": attempts,
            "last_reason": reason,
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        }
        self._save()


def is_file_recording(video_path: str, temp_dir: str = "/mnt/nfs/SG/record/temp") -> bool:
    """检查文件是否仍处于录制或合并阶段。"""
    stem = Path(video_path).stem
    # 检查 temp 目录下是否存在同名 .parts 正在写入目录
    parts_pattern = os.path.join(temp_dir, f"*{stem}*.parts")
    if glob.glob(parts_pattern):
        return True

    # 检查文件大小是否在近期变动
    try:
        s1 = os.path.getsize(video_path)
        time.sleep(2)
        s2 = os.path.getsize(video_path)
        if s1 != s2:
            return True
    except OSError:
        return True

    return False


def wait_for_emby_item(db_path: str, video_path: str, emby_url: str, emby_token: str, max_wait: int = 60) -> bool:
    """检查 Emby 数据库中是否已有该条目，若无则触发 Emby 库扫描并短暂等待。"""
    basename = os.path.basename(video_path)
    stem = os.path.splitext(basename)[0]

    def _check() -> bool:
        if not os.path.isfile(db_path):
            return False
        try:
            conn = sqlite3.connect(db_path, timeout=5)
            row = conn.execute(
                "SELECT Id FROM MediaItems WHERE Path LIKE ? LIMIT 1",
                (f"%{stem}%",),
            ).fetchone()
            conn.close()
            return row is not None
        except sqlite3.Error:
            return False

    if _check():
        return True

    LOGGER.info("条目尚未进入 Emby 媒体库，发送扫描请求并等待入库...")
    refresh_url = f"{emby_url.rstrip('/')}/emby/Library/Refresh"
    try:
        req = urllib.request.Request(
            refresh_url,
            data=b"",
            method="POST",
            headers={"X-Emby-Token": emby_token},
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            LOGGER.debug("触发 Emby 媒体库刷新响应：%s", resp.status)
    except Exception as exc:
        LOGGER.warning("请求 Emby 库刷新异常：%s", exc)

    start_wait = time.time()
    while time.time() - start_wait < max_wait:
        time.sleep(5)
        if _check():
            LOGGER.info("Emby 已检测到条目：%s", basename)
            return True

    LOGGER.warning("等待 %ds 后 Emby 仍未入库该文件，将在下个周期重试", max_wait)
    return False


def process_video_file(
    video_path: str,
    detector_script: str,
    emby_db: str,
    emby_url: str,
    emby_token: str,
    state_mgr: StateManager,
    timeout: int = 1200,
) -> bool:
    """对单个录播文件执行识别与覆盖。"""
    basename = os.path.basename(video_path)
    LOGGER.info("=" * 60)
    LOGGER.info("开始处理新增录播文件：%s", basename)

    # 确认文件未在录制写入中
    if is_file_recording(video_path):
        LOGGER.info("文件仍处于录制或转码状态，跳过等待下次扫描：%s", basename)
        return False

    # 确认 Emby 已入库
    if not wait_for_emby_item(emby_db, video_path, emby_url, emby_token):
        state_mgr.mark_failed(video_path, "Emby未入库")
        return False

    # 调用 asmr_detector 执行识别与覆盖
    cmd = [
        sys.executable,
        detector_script,
        video_path,
        "--update-emby",
        "--emby-db",
        emby_db,
    ]

    LOGGER.info("调用检测程序：%s", " ".join(cmd))
    try:
        proc = subprocess.run(
            cmd,
            env={**os.environ, "EMBY_URL": emby_url, "EMBY_TOKEN": emby_token},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
            timeout=timeout,
        )
        if proc.returncode == 0:
            result_lines = [
                line[len("ASMR_RESULT=") :]
                for line in proc.stdout.splitlines()
                if line.startswith("ASMR_RESULT=")
            ]
            result = None
            if len(result_lines) == 1:
                try:
                    parsed = json.loads(result_lines[0])
                    if (
                        isinstance(parsed, dict)
                        and isinstance(parsed.get("start_sec"), int)
                        and not isinstance(parsed.get("start_sec"), bool)
                        and isinstance(parsed.get("end_sec"), int)
                        and not isinstance(parsed.get("end_sec"), bool)
                    ):
                        result = parsed
                except (json.JSONDecodeError, TypeError):
                    pass
            if result is None:
                LOGGER.warning("检测程序未输出合法的 ASMR_RESULT，不能标记成功：%s", basename)
                state_mgr.mark_failed(video_path, "检测结果缺失或非法")
                return False

            LOGGER.info("文件识别并更新 Emby 成功：%s", basename)
            for line in proc.stdout.splitlines():
                if "ASMR 开始" in line or "ASMR 结束" in line or "ASMR 时长" in line:
                    LOGGER.info("  %s", line.strip())
            state_mgr.mark_success(video_path, result["start_sec"], result["end_sec"])
            return True
        else:
            err_msg = proc.stderr.strip() or proc.stdout.strip()
            LOGGER.warning(
                "文件未能成功识别 ASMR（可能录像不完整或无结束标志）：%s\n"
                "【安全保障】Emby 章节信息保持原样，未进行任何修改。\n"
                "错误详情：%s",
                basename,
                err_msg[-300:] if len(err_msg) > 300 else err_msg,
            )
            state_mgr.mark_failed(video_path, f"识别失败(code {proc.returncode})")
            return False
    except subprocess.TimeoutExpired as exc:
        partial = exc.stderr or exc.stdout
        if isinstance(partial, bytes):
            partial = partial.decode("utf-8", errors="replace")
        partial = (partial or "").strip()
        LOGGER.error(
            "处理文件超时（%d 分钟）：%s%s",
            timeout // 60,
            basename,
            f"\n超时前最后输出：{partial[-500:]}" if partial else "",
        )
        state_mgr.mark_failed(video_path, "处理超时")
        return False
    except Exception as exc:
        LOGGER.error("调用检测脚本异常：%s", exc)
        state_mgr.mark_failed(video_path, str(exc))
        return False


def main() -> int:
    parser = argparse.ArgumentParser(description="尤优Baby ASMR 录播文件监控服务")
    parser.add_argument("--watch-dir", default="/mnt/nfs/SG/record", help="录播文件目录")
    parser.add_argument("--pattern", default="*尤优Baby*.mkv", help="匹配文件名模式")
    parser.add_argument(
        "--state-file",
        default="/root/LiveRecorder/.asmr_processed.json",
        help="状态记录文件路径",
    )
    parser.add_argument(
        "--detector",
        default="/root/LiveRecorder/asmr_detector.py",
        help="asmr_detector.py 脚本路径",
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
        help="Emby 管理员 Token（覆盖 EMBY_TOKEN）",
    )
    parser.add_argument("--interval", type=int, default=60, help="扫描轮询间隔（秒）")
    parser.add_argument(
        "--timeout",
        type=int,
        default=1200,
        help="单个文件的识别超时时间（秒）",
    )
    parser.add_argument("--once", action="store_true", help="单次扫描后退出（非常驻模式）")
    parser.add_argument(
        "--log-file",
        default="/root/LiveRecorder/logs/asmr_monitor.log",
        help="日志文件路径",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="输出调试日志")

    args = parser.parse_args()
    if not args.emby_url or not args.emby_token:
        parser.error("请设置 EMBY_URL 和 EMBY_TOKEN，或指定 --emby-url 和 --emby-token")
    setup_logging(args.verbose, log_file=args.log_file)

    LOGGER.info("ASMR 监控服务启动")
    LOGGER.info("监控目录：%s（匹配模式：%s）", args.watch_dir, args.pattern)
    LOGGER.info("轮询间隔：%d 秒", args.interval)

    state_mgr = StateManager(args.state_file)

    while True:
        try:
            pattern_path = os.path.join(args.watch_dir, args.pattern)
            matched_files = sorted(glob.glob(pattern_path))
            for video_file in matched_files:
                if "尤优Baby" not in os.path.basename(video_file):
                    continue
                if not state_mgr.is_processed(video_file):
                    process_video_file(
                        video_path=video_file,
                        detector_script=args.detector,
                        emby_db=args.emby_db,
                        emby_url=args.emby_url,
                        emby_token=args.emby_token,
                        state_mgr=state_mgr,
                        timeout=args.timeout,
                    )
        except Exception as exc:
            LOGGER.error("扫描主循环异常：%s", exc, exc_info=True)

        if args.once:
            break

        time.sleep(args.interval)

    return 0


if __name__ == "__main__":
    sys.exit(main())
