<img src="https://socialify.git.ci/auqhjjqdo/LiveRecorder/image?font=Inter&forks=1&issues=1&language=1&name=1&owner=1&pattern=Circuit%20Board&pulls=1&stargazers=1&theme=Auto" alt="LiveRecorder"/>

## 相较原项目改动：
- 增加`blackwords` `whitewords`通过正则过滤直播标题
- 增加`disable_hours` 禁用录播时间段，支持指定时区 `"05:00-21:00/Asia/Shanghai"`
- 增加 HEVC QSV 录播转码队列，录制合并完成后自动硬件转码为 HEVC 编码 MKV
## 简介

一款无人值守直播录制脚本，基于强大的[Streamlink](https://streamlink.github.io)
实现多平台直播源录制，通过挖掘直播平台官方API以轮询方式实现直播开播检测，致力于用最少的代码实现最多的功能

## 已支持平台

- [x] 哔哩哔哩
- [x] 斗鱼
- [x] 虎牙
- [x] 抖音
- [x] YouTube
- [x] Twitch
- [x] NicoNico
- [x] TwitCasting
- [x] Afreeca
- [x] Pandalive
- [x] Bigolive
- [x] Pixiv Sketch
- [x] Chaturbate
- [ ] 更多平台欢迎PR

## 说明

- 不建议同时录制过多直播，可能会出现不可预见的问题
- 部分直播平台（如Pandalive）存在风控，请谨慎使用
- 因个人精力有限，小众直播平台的支持可能存在问题，新增直播平台欢迎PR
- 本脚本仅用于无人值守录制，有关UI界面和录制拆分等通过后期软件可以实现的功能不考虑添加

## 已知bug

- YouTube在录制单个频道多开直播间时会出现频繁中断，暂时无法修复
- 斗鱼直播因使用js引擎可能出现偶发的解析错误，会自动重试录制
- Bigolive存在部分用户录制花屏，原因未知

## 使用

### 安装FFmpeg

[FFmpeg官方下载页面](https://ffmpeg.org/download.html)

根据你的运行平台安装对应版本，并添加环境变量确保全局调用

### 下载

当前支持Windows, Mac和Linux平台（amd64架构），请前往Release下载对应平台的可执行程序

[Release下载页面](https://github.com/auqhjjqdo/LiveRecorder/releases)

下载解压后修改配置，直接运行二进制文件即可

### 源码运行

在不支持的平台运行时可使用源码运行，安装好Python后在命令行输入以下命令即可

```shell
# 下载源码（没有git可以直接从release下载Source code）
git clone https://github.com/auqhjjqdo/LiveRecorder.git
cd LiveRecorder
# 安装依赖
python3 -m pip install .
# 源码运行
python3 live_recorder.py
```

## 配置

配置文件存储于`config.json`，该文件位于可执行程序相同目录

修改示例配置文件`config.sample.json`后务必重命名为`config.json`

文件内容要求严格按照json语法，请前往[在线json格式化网站](https://www.bejson.com/)校验后再修改

### 代理配置

`proxy`的值为代理地址，支持http和socks代理，格式为`protocol://[user:password@]ip:port`

例如`http://127.0.0.1:7890`、`socks5://admin:passwd@127.0.0.1:1080`

建议优先使用http代理，目前socks5代理存在一定兼容性问题

无需代理时去除引号填写`null`或删除该字段即可

### 输出目录配置

`output`字段为录制文件输出后保存的目录路径，非必填字段（请勿填写空字符串），默认输出到运行目录的`output`文件夹

路径分隔符请使用`/`，防止出现转义导致的不兼容问题

支持相对路径和绝对路径，例如`output/video`、`/tmp/output`、`D:/output`

### 临时目录配置

`tempfolder`字段为录制过程中临时文件的保存目录，非必填字段（请勿填写空字符串）

配置后会先录制到该目录，待录制结束且`format`封装完成后，再移动到`output`配置的最终保存目录

未配置时默认直接写入`output`目录，行为与旧版本一致

路径分隔符请使用`/`，防止出现转义导致的不兼容问题

支持相对路径和绝对路径，例如`temp`、`/tmp/live_temp`、`D:/live_temp`

### 全局输出格式配置

`format`字段为录制结束后的封装格式，非必填字段

配置在根级时作为所有录制用户的默认输出格式；单个用户内配置`format`时优先级高于全局配置

例如根级配置`"format": "mp4"`后，未单独配置`format`的斗鱼、抖音等录制也会在完成后封装为`mp4`

### NFO元数据配置

`nfo_mode`字段用于控制是否在视频文件旁生成同名`.nfo`文件，非必填字段

可填`movie`或`tvshow`。`movie`会生成电影模式NFO；`tvshow`会生成剧集模式NFO，单个录制视频会写为一集的`episodedetails`元数据，便于Emby按NFO读取真实直播标题

配置在根级时作为所有录制用户的默认NFO模式；单个用户内配置`nfo_mode`时优先级高于全局配置。删除该字段或填写空值时不生成NFO

### 录播转码队列配置

开启后，录制合并完成的文件不再直接输出到`output`目录，而是进入后台转码队列，使用 Intel QSV 硬件加速将 H.264 编码 MP4 转码为 HEVC 编码 MKV（文件名不变，仅扩展名变为`.mkv`），修复 H.264 直播流时间戳/码流异常在 Emby 等播放器中的播放问题

| 字段                        | 含义             | 默认值                 | 说明                                                                                       |
|---------------------------|----------------|---------------------|------------------------------------------------------------------------------------------|
| transcode_enabled         | 是否开启转码队列    | `false`             | 关闭时保持原有行为，录制文件直接输出 MP4                                                          |
| transcode_delete_source   | 转码成功后删除源文件  | `false`             | 该值在任务入队时读取并快照，之后修改配置仅影响之后新入队的任务；`false`时源 MP4 作为备份移到`output`目录（与`.mkv`同名），稳定后改`true`仅保留转码结果 |
| transcode_qsv_device      | QSV 渲染节点路径    | `/dev/dri/renderD129` | 留空时由 FFmpeg 自动选择                                                                        |

转码使用 FFmpeg 时优先调用`/usr/lib/jellyfin-ffmpeg/ffmpeg`（Jellyfin 自带版本，QSV 兼容性更好），未安装时回退系统`ffmpeg`；`ffprobe`同理
| transcode_bitrate_percent | 目标码率百分比      | `65`                | 目标码率为源视频码率的该百分比，源码率由`ffprobe`读取（缺失时回退容器总码率）                                |

视频解码使用软件解码（QSV 硬解输出的显存帧无法在录制中途分辨率变化时重建滤镜链），编码使用 QSV 硬件加速；音频重编码为`AAC`以重建录制拼接点异常的时间轴，码率探测自源音频流（缺失时回退`320k`）

转码队列固定使用根级`tempfolder`下的`.transcode_queue`目录（忽略单个用户的`tempfolder`覆盖），所有直播间共享同一转码通道串行处理，硬件资源不被并行占用

- NFO 文件在转码成功后生成于最终`.mkv`文件旁，文件名天然匹配
- 录制结束后立即入队返回，不阻塞直播检测；输出目录在转码完成前不会出现中间状态文件
- 转码成功后自动删除该任务的临时目录：`transcode_delete_source` 为`true`时连同源文件一并删除，为`false`时先把源 MP4 移到`output`目录（与`.mkv`同名）保留备份，再删除任务目录
- 程序重启时自动恢复：未完成任务继续处理，中断任务重置后重新转码
- 转码失败的任务保留源文件与该任务的`ffmpeg.log`日志，标记为`failed`后不会自动重试（避免坏源无限消耗硬件），可修复后手动将任务目录`job.json`中的`status`改回`pending`重试
- 全局`tempfolder`所在磁盘需同时容纳源 MP4 与转码中间文件（单个任务约 2 倍源文件大小）；若不保留源文件备份（`transcode_delete_source`为`true`），转码期间仍会占用临时空间但完成后即释放

### 直播流超时配置

`stream_timeout`和`stream_segment_timeout`用于控制Streamlink读取直播流和分片的超时时间，单位为秒，非必填字段，默认均为`60`

配置在根级时作为所有录制用户的默认超时时间；单个用户内配置时优先级高于全局配置

### 直播录制配置

按照示例修改`user`列表，注意逗号、引号和缩进

| 字段       | 含义          | 可填内容                                                                                        | 是否必填 | 备注                             |
|----------|-------------|---------------------------------------------------------------------------------------------|------|--------------------------------|
| platform | 直播平台        | 直播平台的英文名或拼音                                                                                 | 必填   | 必须为首字母大写                       |
| id       | 直播用户id      | 直播平台的房间号或用户名                                                                                | 必填   | 参考config文件示例格式<br/>一般在直播网址即可找到 |
| name     | 自定义主播名      | 任意字符                                                                                        | 非必填  | 用于录制文件区分<br/>未填写时默认使用id        |
| interval | 检测间隔        | 任意整数或小数                                                                                     | 非必填  | 默认检测间隔为10秒                     |
| format   | 输出格式        | 例如`ts`、`flv`、`mp4`、`mkv`等<br/>详见[FFmpeg官方文档](https://ffmpeg.org/ffmpeg-formats.html#Muxers) | 非必填  | 优先级高于根级`format`<br/>未配置时使用根级`format`，均未配置则使用直播流输出格式 |
| nfo_mode | NFO元数据模式   | `movie`、`tvshow`                                                                              | 非必填  | 优先级高于根级`nfo_mode`<br/>未配置时不生成NFO |
| output   | 输出目录        | 与[输出目录配置](#输出目录配置)相同                                                                        | 非必填  | 优先级高于[输出目录配置](#输出目录配置)         |
| tempfolder | 临时目录      | 与[临时目录配置](#临时目录配置)相同                                                                        | 非必填  | 优先级高于[临时目录配置](#临时目录配置)         |
| stream_timeout | 直播流读取超时 | 秒数                                                                                         | 非必填  | 优先级高于根级`stream_timeout`             |
| stream_segment_timeout | 直播流分片超时 | 秒数                                                                                         | 非必填  | 优先级高于根级`stream_segment_timeout`     |
| proxy    | 代理          | 与[代理配置](#代理配置)相同                                                                            | 非必填  | 优先级高于[代理配置](#代理配置)             |
| headers  | HTTP 标头     | 参考[官方文档](https://developer.mozilla.org/zh-CN/docs/Web/HTTP/Headers)                         | 非必填  | 可用于部分需请求头验证的网站                 |
| cookies  | HTTP Cookie | `key=value`<br/>多个cookie使用`;`分隔                                                             | 非必填  | 可用于录制需登录观看的直播                  |

### 注意事项

#### 哔哩哔哩的房间号

部分主播的B站房间号在使用网页打开时地址栏默认显示的是短号，并不是真实的房间号，如需获取真实房间号可以打开

`https://api.live.bilibili.com/xlive/web-room/v2/index/getRoomPlayInfo?room_id=短号`

返回的数据中`room_id`后的数字即真实房间号

#### 哔哩哔哩的清晰度

由于哔哩哔哩的限制，未登录用户无法观看较高画质的直播，因此需要在配置文件中添加`cookies`字段（仅需`SESSDATA`）以获取原画清晰度的直播流

#### 斗鱼的房间号

斗鱼直播同哔哩哔哩在部分直播间的房间号显示的是短号，获取真实房间号可打开F12开发者工具，在控制台输入`room_id`，返回的数字即真实房间号

#### YouTube的频道ID

YouTube的频道ID一般是由`UC`开头的一段字符，由于YouTube可以自定义标识名，打开YouTube频道时网址会优先显示标识名而非频道ID

获取YouTube的频道ID可以使用以下网站：

https://seostudio.tools/zh/youtube-channel-id

https://ytgear.com/youtube-channel-id


#### NicoNico的用户ID和频道ID

NicoNico的直播分为用户直播和频道直播，其ID分别以`co`和`ch`开头再加上一段数字，但NicoNico的直播间一般是以`lv`开头的视频ID，获取用户ID或频道ID可在F12开发者工具的控制台输入`NicoGoogleTagManagerDataLayer[0].content`，在返回的数据中`community_id`或`channel_id`的值即对应的用户ID或频道ID

其中部分频道在使用频道ID时无法获取到最新直播，此问题暂时无解，请使用`lv`视频ID代替

#### TwitCasting的检测间隔

由于直播检测请求使用了HTTP
Keep-Alive长连接防止频繁建立TCP通道导致性能下降，但TwitCasting的服务器要求10秒内无请求则关闭连接，所以配置文件在添加TwitCasting的直播时尽量加入`interval`
字段并将检测间隔设为小于10秒，以免频繁出现请求协议错误

## 输出文件

输出文件会在录制结束后使用ffmpeg封装为配置文件自定义的输出格式，音视频编码为直播平台直播流默认（一般视频编码为`H.264`
，音频编码为`AAC`），录制清晰度为最高画质。直播流读取超时时保留已写入的分段并重新获取直播流。

录制结束后仅尝试合并时间连续且编码、分辨率、帧率及音频参数兼容的分片。合并失败或不满足合并条件的分片会独立输出，文件名按`[标题] - Part 01`格式编号

是否将视频分片转为 HEVC 由`transcode_enabled`决定：开启时转码为 HEVC MKV，关闭时保留源编码并按配置封装。探测或输出校验失败时保留源分片；仅空文件直接删除。分段转码成功且`transcode_delete_source`关闭时，原片备份到临时目录下的`originals/`。

输出文件名命名格式为`[年.月.日 时.分.秒][平台][主播名]直播标题.格式`，日期时区为系统默认时区

配置`nfo_mode`后会在最终输出目录生成与视频同名的`.nfo`文件。`tvshow`模式下，视频会作为某一集写入NFO，标题使用直播标题，节目名使用主播名
