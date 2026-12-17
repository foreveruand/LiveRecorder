import asyncio
import json
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
import xml.etree.ElementTree as ET
from http.cookies import SimpleCookie
from pathlib import Path
from typing import Any, Dict, Optional, Union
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
from streamlink.stream import StreamIO, HTTPStream, HLSStream
from streamlink_cli.main import open_stream
from streamlink_cli.output import FileOutput
from streamlink_cli.streamrunner import StreamRunner

recording: Dict[str, Any] = {}


class LiveRecoder:
    def __init__(self, config: dict, user: dict):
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
        while True:
            try:
                # 禁用时段检查：在禁用时间内只等待，不发起任何请求
                if self.is_disabled_now():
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
                if state == "1":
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
            {"stream-segment-timeout": 60, "hls-segment-queue-threshold": 10}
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

    def finalize_recording(self, recorded_path: Path) -> Path:
        output_path = self.get_output_path(recorded_path.name)
        if recorded_path.resolve() == output_path.resolve():
            return output_path
        output_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(recorded_path), str(output_path))
        logger.info(f"{self.flag}录制文件已移动到输出目录：{output_path}")
        return output_path

    def write_nfo(self, video_path: Path, title: str, recorded_at: datetime) -> None:
        if not self.nfo_mode:
            return

        mode = str(self.nfo_mode).strip().lower()
        if mode == "movie":
            root = ET.Element("movie")
            ET.SubElement(root, "title").text = title
            ET.SubElement(root, "originaltitle").text = f"{self.name} - {title}"
            ET.SubElement(root, "year").text = recorded_at.strftime("%Y")
            ET.SubElement(root, "premiered").text = recorded_at.strftime("%Y-%m-%d")
            ET.SubElement(root, "studio").text = self.platform
            ET.SubElement(root, "plot").text = (
                f"平台：{self.platform}\n"
                f"主播：{self.name}\n"
                f"录制时间：{recorded_at.strftime('%Y-%m-%d %H:%M:%S')}"
            )
        elif mode == "tvshow":
            root = ET.Element("episodedetails")
            ET.SubElement(root, "title").text = title
            ET.SubElement(root, "showtitle").text = self.name
            ET.SubElement(root, "season").text = recorded_at.strftime("%Y%m%d")
            ET.SubElement(root, "episode").text = recorded_at.strftime("%H%M%S")
            ET.SubElement(root, "aired").text = recorded_at.strftime("%Y-%m-%d")
            ET.SubElement(root, "premiered").text = recorded_at.strftime("%Y-%m-%d")
            ET.SubElement(root, "year").text = recorded_at.strftime("%Y")
            ET.SubElement(root, "studio").text = self.platform
            ET.SubElement(root, "plot").text = (
                f"平台：{self.platform}\n"
                f"主播：{self.name}\n"
                f"录制时间：{recorded_at.strftime('%Y-%m-%d %H:%M:%S')}"
            )
        else:
            logger.warning(
                f'{self.flag}未知nfo_mode配置："{self.nfo_mode}"，跳过NFO生成'
            )
            return

        nfo_path = video_path.with_suffix(".nfo")
        ET.ElementTree(root).write(nfo_path, encoding="utf-8", xml_declaration=True)
        logger.info(f"{self.flag}NFO文件已生成：{nfo_path}")

    def run_record(self, stream: Union[StreamIO, HTTPStream], url, title, format):
        # 获取输出文件名
        recorded_at = datetime.now()
        filename = self.get_filename(title, format, recorded_at)
        if stream:
            logger.info(f"{self.flag}开始录制：{filename}")
            try:
                # 调用streamlink录制直播
                recorded_path = self.stream_writer(stream, url, filename)
                # 录制成功、format配置存在且不等于直播平台默认格式时运行ffmpeg封装
                if recorded_path and self.format and self.format != format:
                    recorded_path = self.run_ffmpeg(recorded_path)
                if recorded_path:
                    output_path = self.finalize_recording(recorded_path)
                    self.write_nfo(output_path, title, recorded_at)
            finally:
                recording.pop(url, None)
                logger.info(f"{self.flag}停止录制：{filename}")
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
                if self.format and self.format != format:
                    record_path = self.run_ffmpeg(record_path)
                output_path = self.finalize_recording(record_path)
                self.write_nfo(output_path, title, recorded_at)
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

    def stream_writer(self, stream, url, filename) -> Optional[Path]:
        logger.info(f"{self.flag}获取到直播流链接：{filename}\n{stream.url}")
        record_path = self.get_record_path(filename)
        output = FileOutput(record_path)
        recorded_path = None
        try:
            stream_fd, prebuffer = open_stream(stream)
            record_path.parent.mkdir(parents=True, exist_ok=True)
            output.open()
            recording[url] = (stream_fd, output)
            logger.info(f"{self.flag}正在录制：{filename}")
            StreamRunner(stream_fd, output, show_progress=True).run(prebuffer)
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
            str(new_recorded_path),
            codec="copy",
            map_metadata="-1",
            movflags="faststart",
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


class Douyu(LiveRecoder):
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
                title = re.search('"introduction":"(.*?)"', response).group(1)
                await asyncio.to_thread(
                    self.run_record_with_streamlink_cli, url, title, "flv"
                )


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
                if data := response["data"]["data"]:
                    data = data[0]
                    if data["status"] == 2:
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
        for match in jsonpath:
            video = match.value
            if '"style": "LIVE"' in json.dumps(video):
                url = f"https://www.youtube.com/watch?v={video['videoId']}"
                title = video["headline"]["runs"][0]["text"]
                if url not in recording:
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
                title = response[0]["data"]["user"]["lastBroadcast"]["title"]
                options = Options()
                options.set("disable-ads", True)
                stream = (
                    self.get_streamlink().streams(url, options).get("best")
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")


class Niconico(LiveRecoder):
    async def run(self):
        url = f"https://live.nicovideo.jp/watch/{self.id}"
        if url not in recording:
            response = (await self.request(method="GET", url=url)).text
            if '"content_status":"ON_AIR"' in response:
                title = json.loads(
                    re.search(
                        r'<script type="application/ld\+json">(.*?)</script>', response
                    ).group(1)
                )["name"]
                stream = (
                    self.get_streamlink().streams(url).get("best")
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")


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
                response = (await self.request(method="GET", url=url)).text
                title = re.search(
                    '<meta name="twitter:title" content="(.*?)">', response
                ).group(1)
                stream = self.get_streamlink().streams(url).get("best")  # Stream[mp4]
                await asyncio.to_thread(self.run_record, stream, url, title, "mp4")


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
                title = response["CHANNEL"]["TITLE"]
                stream = (
                    self.get_streamlink().streams(url).get("best")
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")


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
                title = response["media"]["title"]
                stream = (
                    self.get_streamlink().streams(url).get("best")
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")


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
                title = response["data"]["roomTopic"]
                stream = HLSStream(
                    session=self.get_streamlink(), url=response["data"]["hls_src"]
                )  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")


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
                live = list(lives.values())[0]
                title = live["name"]
                streams = HLSStream.parse_variant_playlist(
                    session=self.get_streamlink(), url=live["owner"]["hls_movie"]
                )
                stream = list(streams.values())[0]  # HLSStream[mpegts]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")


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
                title = self.id
                streams = HLSStream.parse_variant_playlist(
                    session=self.get_streamlink(), url=response["url"]
                )
                stream = list(streams.values())[2]
                await asyncio.to_thread(self.run_record, stream, url, title, "ts")


async def run():
    with open("config.json", "r", encoding="utf-8") as f:
        config = json.load(f)
    try:
        tasks = []
        for item in config["user"]:
            platform_class = globals()[item["platform"]]
            coro = platform_class(config, item).start()
            tasks.append(asyncio.create_task(coro))
        await asyncio.wait(tasks)
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        logger.warning("用户中断录制，正在关闭直播流")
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
