# 更新记录

## v1.4.4 · 2026-12-13

- Go 播放分流新增「光鸭起播加速」。单片详情或播放信息通过 NovaEmby 鉴权后，按已确定的版本提前取链，复用文件头、片尾索引和相邻字幕片段。分段尚未就绪时保留原始 302 跳转。
- 前台播放优先，预读只用空闲名额。YaMM 发起的 CD2 光鸭挂载、原生 API、直链探测和起播分段读取共享每秒 5 次的上限。

## v1.4.3 · 2026-12-13

- 修复手工授权的额外视频目录缺少 YaMM STRM 索引时原生取链失败的问题。使用 NovaEmby 调用令牌精确查询 CD2 文件 ID，核验后交给光鸭签发。YaMM 管理的目录仍须核对唯一的已生成记录。
- CD2 光鸭挂载和原生 API 合计每秒最多发起 5 次请求，覆盖内置播放转发和预取。原生请求保留串行、2 秒间隔与退避。

## v1.4.2 · 2026-12-13

- 优化 CD2 目录解析、直链连接复用、整理查询和 STRM 统计，减少整理繁忙时的播放等待。
- STRM 推送按方案轮转，每批最多 64 条到期路径。同批同目录的多条视频变更共享目录刷新，积压超过 500 条时不再自动改扫源根目录。
- 光鸭原生取链与已提交任务的状态核对优先，保留请求间隔与退避。下一集预取遇到短时繁忙时最多再等 7 秒。
- 参见[第四阶段测试](docs/STAGE4.md)和[第五、六阶段性能对照](docs/STAGE5-6.md)。

## v1.4.1 · 2026-12-13

- OM 缓存中心移除历史同步。仅按需下载本地缺少的缓存，两端都未命中且确认归档成功后回填本次记录。旧同步队列不会继续上传。
- 每位用户只需一个 API Key，新用户默认读写。升级后保留原读取密钥、用户权限和配额，原独立写入密钥停用。读取现有只读库请显式指定 `-read-only`。
- OM 服务端校验用户、文件指纹、查询结果、TMDB 资料及素材内容，拒绝越权读写和冲突覆盖。

## v1.4.0 · 2026-12-13

- 新增独立的「OM 缓存中心」，可查询本地缓存、测试远程读写权限并按需同步历史缓存。升级后沿用本地库，接入远程库需单独配置。
- 新增可单独部署的 Go 服务 `yamm-om` 和管理后台。支持用户及读写密钥管理、按用户设置查询和回填 QPS、每日查询额度、素材并发与请求日志。
- YaMM 按远程服务返回的 429 和等待时间退避，区分全局与单项限流。查询额度用尽时仍可使用本地缓存。
- 优化整理目录索引和 STRM 素材批处理，同剧多集复用共享图片。片名还原不确定时结合转存目录、资源标题和 TMDB 候选进一步确认，逐集核对季集信息。

## v1.3.8 · 2026-12-13

- 自动整理识别带小标题、规格和单集日期的编号文件。同一目录在本轮整理中复用经 TMDB 核实的剧集身份，逐集校验季集编号，首集被洗版淘汰后仍可复用。
- 遇到混放记录、特殊篇或独立年份时单独识别。保留人工纠错和否定记录，借用目录身份的分集不增加片名记忆验证次数。

## v1.3.7 · 2026-12-12

- 自动整理支持 YaMM 转存成功、CD2 推送和可选的入口目录轮询。按路径合并变更，刷新相关父目录，暂停和重启后保留未完成的变更。
- 到期回执、源目录复核和人工待确认操作可以独立触发。新方案默认每 60 分钟全量补扫，升级保留已保存的间隔。
- 自动整理卡片展示触发来源、监听状态、待核对路径数和下次全量补扫时间。
- STRM 生成改为方案卡片，支持新增、编辑、预览、扫描、停止、查看日志和删除方案。删除后的方案编号不再复用。

## v1.3.6 · 2026-12-12

- 自动整理卡片增加「删除」入口。确认后移除方案配置、整理记录、待确认项和断点，保留源文件和已归档的媒体。
- 至少保留一个方案。运行中、排队中、已绑定 STRM、正在用于流量统计或仍有移动与回收回执待核对的方案受到删除保护。
- 修复删除初始方案后重启又出现的问题，避免旧页面因方案编号复用而误删新方案。

## v1.3.5 · 2026-12-12

- 「自动整理」首页改为方案卡片，展示目录、整理状态、运行进度和下次整理时间。点击卡片进入原有详情页。
- 卡片支持立即整理、暂停保存断点、继续整理及取消排队。取消排队时核对任务编号，避免误停已开始的整理。
- 每个方案有独立的待确认资源页。可按源路径或原因搜索、重新整理或确认丢弃，回执待核对项和处理记录分开展示。
- 方案详情仅展示当前方案的整理进度。新增方案支持空白创建或复制配置，也可在方案配置中修改名称。

## v1.3.4 · 2026-12-12

- 在「NovaEmby 集成」增加光鸭播放取链选项。默认沿用 CD2，也可使用已生成的 STRM 索引和光鸭登录账号原生取链。
- 支持预取同季下一集，默认关闭。原生模式在当前集成功取链 3 秒后预取，CD2 模式根据已有媒体时长在预计片尾前 3 分钟预取。
- 缓存按取链方式和凭据隔离，合并同一资源的并发请求。根据签名有效期设置缓存时间，空闲后复用时检查失效链接。
- 增加播放和预取请求记录，展示耗时、缓存命中和失败原因。播放准备和视频流按所选媒体版本分流。

## v1.3.3 · 2026-12-12

- 修复外部整理方案误触发定时任务、时间戳变化导致重复移动，以及删除方案时丢失未决回执的问题。
- 为未决回执和缺失的源目录增加渐进退避。因设置变化跳过核对时不增加退避次数。
- 原生回收的批次和提交标记一起落盘，切换源目录后继续核对原任务。自动清理结果不明时拦截重复删除。
- 修复父目录推送误清除 STRM 子文件待办的问题，保留尚未可见的归档文件供后续核对。
- 扫码登录与令牌刷新串行执行，转存任务绑定登录会话。重试确认绑定当前任务版本，过期时请刷新页面重新核对。

## v1.3.2

- 洗版可用 OM 实测资料补全评分字段，分辨率、视频编码冲突转待确认。
- 复用季集解析、视频回执清单与 STRM 同目录查询，保留写入校验。合并同凭据池中相同的在途 TMDB 请求。
- 整理完成直接加入匹配的 STRM 推送队列，整理记录展示媒体信息、缓存和媒体库通知进展。

## v1.3.1 · 2026-12-12

- 整理恢复后重新核对片名纠错、洗版规则和回收回执，拒绝不完整的目录清单。
- 区分同名不同年份剧集，修复同名视频换扩展名后的 STRM 归属和 OM 海报跨类型复用。
- 持久化 STRM 推送，支持临时读取失败重试，补齐媒体库通知配置与生成记录。切换通知地址需重填令牌。
- 修复多链接提取码、流量归集、缓存清除反馈和源码打包，优化归档反查与回收核对。

## v2026.12.06.6

### 对齐现网 NovaEmby 多版本元数据契约与默认主版本兼容

- **恢复省略 `MediaSourceId` 时的主版本路由（`app/nova_play_router.py`）**：多版本条目未携带 `MediaSourceId` 时恢复按主版本 `Item.Path` 路由，与显式选择副版本（如 `ms-115`）按 `(item_id, media_source_id)` 独立缓存互不串味。
- **多版本虚拟来源统一按 `MediaSourceId` 源级查询（`app/nova_play_router.py`）**：适配现网 8098 契约（同条目下所有版本共享同一父条目 `ItemId`），多版本虚拟地址不再因 `ItemId == Item.Id` 回退到主版本 `Item.Path`，一律优先调用 `GET /emby/Items?Ids=<MediaSourceId>&Fields=Path,MediaSources` 查询选中版本。
- **严格核对源级查询回包身份（`app/nova_play_router.py`）**：仅在回包 `MediaSources[].Id` 精确匹配请求的 `MediaSourceId`（单源回包使用其版本级 `Path`，多源回包仅使用选中源自身真实路径）时才采用；无关 HTTP 200 条目或未包含所选源的回包一律视为未知，保守走默认上游且不写入路由缓存。
- **回归验证**：`tests/test_review_fixes.py` 新增省略 `MediaSourceId` 不串缓存、现网同父 `ItemId` 契约及无关 HTTP 200 回包拦截用例（17/17），关联模块 Python 98/98 与前端 24/24 全部通过。

## v2026.12.06.5

### NovaEmby 多版本虚拟播放地址精准分流修复

- **多版本虚拟地址按 `MediaSourceId` 解析真实路径（`app/nova_play_router.py`）**：
  - 仅在单版本条目或权威元数据 `MediaSource.ItemId == Item.Id` 确认所选版本即为主版本时，才允许回退使用 `Item.Path`；
  - 当多版本条目中选中的 `MediaSource` 仅提供 `/Videos/<id>/original` 等虚拟播放地址时，通过只读元数据查询 `GET /emby/Items?Ids=<ItemId|MediaSourceId>&Fields=Path,MediaSources`（或可选注入的 `media_source_resolver`）获取该版本的真实 STRM/归档路径，彻底解决主版本为光鸭或 115 时另一版本误分流的问题；
  - 多版本仍缺少版本真实路径关联时，不盲目借用主版本 `Item.Path`，记录实例、条目与媒体源 ID 后保守走默认上游，且**不写入路由缓存**，待元数据补齐后可立即重新核对；
  - 保持按 `(item_id, media_source_id)` 独立缓存、运行时代际 `generation` 防竞态及单次在途请求上游快照一致性。
- **回归验证**：`tests/test_review_fixes.py` 补全主版本为光鸭/115、两源全虚拟地址、冷/热缓存交替请求、交换媒体源顺序及缺失来源不污染缓存等全量验收用例（15/15），关联模块 Python 96/96 与前端 24/24 全部通过。

## v2026.12.06.4

### 验收边界问题修复

- **显式 `MediaSourceId` 虚拟流路径回退匹配（`app/nova_play_router.py`）**：当播放器显式指定 `MediaSourceId` 且 NovaEmby 返回的 `MediaSources[].Path` 为虚拟流地址（如 `/Videos/.../original`、`/emby/videos/...` 或 `http(s)://`）时，回退使用 `Item.Path` 判断是否命中光鸭直连前缀，修复光鸭请求误走 115 默认代理的问题；多版本且含真实磁盘路径的 115 媒体源仍严格走默认代理。
- **定向复查复用已刷新的子目录清单（`app/organizer.py`）**：`walk_targeted()` 将已 `refresh=True` 拉取的目录清单直接回填至 `refreshed_parents`，消除 `scan()` 主循环对同一子目录的第二次强制刷新，避免二次刷新超时导致其他健康目录被阻断。
- **切换 NovaEmby 实例时在途请求上游快照一致（`app/nova_play_router.py`）**：`resolve_stream_upstream()` 随分类结果一并返回发起查询时的 `(direct_base, default_base)` 快照，`proxy()` 按该快照转发本次在途播放流，确保旧实例分类结果既不回填新缓存，也不会把本次流送往切换后的新实例。
- **回滚端口释放说明（`README.md`）**：明确说明仅在 WebUI 停用内置服务不会释放 Compose 宿主机端口，恢复旧独立容器前需先注释/移除对应 `19799`/`29991` 映射并重建主容器。
- **回归验证**：`tests/test_review_fixes.py` 新增虚拟流路径、定向复查单次刷新计数与切实例在途隔离测试（13/13），关联模块 Python 94/94 与前端 24/24 全部通过。

## v2026.12.06.3

### 复测 5 项问题修复与多版本播放精准分流

- **停止时彻底收束预识别子任务（`app/organizer.py`）**：并发预识别改用显式 Task 管理并监听 `run.stop.wait()`，停止或异常时在 `finally` 中取消并 `await` 全部在途子任务后再进入 `stopped` 终态，确保任务终止后不再写入调用记录或识别记忆库。
- **命名规则绑定剧集同批 TMDB 复用（`app/organizer.py`）**：预识别分组改用 `rules.name_rules()` 与串行规划一致的季集线索；若预识别因并发顺序产生暂时 `Review`，且串行落位前同目录已出现 `series_cache` 或 `sibling_series_evidence`，自动用新证据重新核对并归档。
- **定向复查单目录超时隔离（`app/organizer.py`）**：`walk_targeted()` 逐目录捕获 `DriveError`，将失败目录与对应路径记入日志并保留待复查状态，继续完成其余健康目录的文件归档，末尾再汇总上报部分目录刷新失败。
- **共享索引根不越界 + 多版本条目按 `MediaSourceId` 分流与缓存（`app/nova_play_router.py`）**：
  - `effective_prefixes()` 仅在存在未显式指定 `nova_series_index` 的光鸭 NovaEmby 方案时才追加环境变量全局索引根，避免共享 `/series-index` 根误命中 `/series-index/115`。
  - 新增 `extract_media_source_id()`，对多版本条目严格按请求的 `MediaSourceId` 匹配对应媒体源路径，并将路由缓存键升级为 `(item_id, media_source_id)`，交替切换光鸭与 115 版本互不串味。
- **README 接入模板端口与无损回滚流程（`README.md`）**：同步将接入模板中的 `19799`/`29991` 改为可选注释，明确先以备用端口验证等价性、再切换正式入口且验证期保留旧独立容器以便随时回滚。
- **回归验证**：`tests/test_review_fixes.py` 扩展至 12 项覆盖全部复测场景，关联模块 Python 93/93 与前端 `tests/test_clear_ui.cjs` 24/24 全部通过。

## v2026.12.06.2

### 审查问题修复（4 项 P1 + 5 项 P2）与回归测试加固

- **[P1] 光鸭挂载根变更保护（`app/main.py`）**：`POST /api/settings/guangya-mount` 切换根路径前先检查是否有进行中的整理/淘汰清理任务，或仍有整理方案的 `source` / `archive` / `retired` 引用旧挂载根，存在引用时拒绝修改，防止转存与清理保护失效。
- **[P1] Compose 端口默认不冲突（`compose.yaml` / `README.md`）**：默认仅发布 `8080:8080`，`19799` 与 `29991` 改为显式取消注释后启用，并补充旧独立服务平滑切换顺序，避免升级旧部署时端口占用导致主容器启动失败。
- **[P1] 预识别隔离异常集号（`app/organizer.py`）**：预识别分组循环捕获 `parse_name()` 的 `(Review, ValueError)`（如 `S01E10-E08`），交回主循环逐文件标记 `review`，不再中断整轮自动整理。
- **[P1] 播放分流自动前缀排除非光鸭方案（`app/nova_play_router.py`）**：`effective_prefixes()` 仅同步 `source` 属于当前光鸭挂载根且匹配当前 `direct_upstream` 的 STRM 方案，防止 115 方案被误加入直连名单而绕过 `resource-tool`。
- **[P2] 定向复查错误上抛与时间戳重试补记（`app/organizer.py`）**：`walk_targeted()` 不再静默吞掉 `DriveError`；仅写入时间变化回退 `waiting` 时同步登记 `run.unstable_paths.add(source)`。
- **[P2] 旧 STRM 方案保存不误取消通知（`app/strm.py`）**：对比规范化后的 `nova_series_index`，修复旧方案缺失字段（`None`）与新表单空字符串（`''`）被误判为变更而清空 `notice_due` 的问题。
- **[P2] 分流代理跨实例凭据隔离与缓存代际防竞态（`app/nova_play_router.py`）**：仅在同 `emby_url` 时复用 STRM 方案令牌，切换 `direct_upstream` 且留空时清空旧令牌；引入 `RouterRuntime.generation` 丢弃旧配置下飞行中查询的缓存写回。
- **[P2] 内置代理不接管主进程停止信号（`app/nova_play_router.py`）**：覆盖 Uvicorn 0.34.2+ 的 `server.capture_signals = nullcontext`，由主服务统一接收 `SIGTERM`/`SIGINT`。
- **[P2] 字幕归档使用移动后最新源目录快照（`app/organizer.py`）**：`apply()` 使用移动后强刷得到的源目录清单传给 `archive_companion_subtitles()` 并更新 `refreshed_parents`，修复同目录多部电影依次移走时漏归档通用字幕的问题。
- **回归测试**：新增 `tests/test_review_fixes.py`（8 项全覆盖），关联模块 Python 89/89 与前端 `tests/test_clear_ui.cjs` 24/24 全部通过。

## v2026.12.06.1

### 架构调整：单容器即插即用（纯 WebUI 全量配置）与自动整理性能优化

本次更新旨在支持在任意已有 `NovaEmby + MediaTidy` 项目中通过**追加单个 `sbtg2cloud` 容器 + 纯 WebUI 配置**即可获得完整功能（无需额外伴生容器或必填业务环境变量），同时针对自动整理链路实施了 P0/P1 级提速改造。

#### 1. 单容器即插即用架构调整（WebUI 全量配置）
- **内置 NovaEmby CD2 直链兼容与缓存服务（`app/nova_cd2_service.py` / `app/main.py` / `scripts/nova_cd2_compat.py`）**：
  - 将原独立容器脚本抽离为受主进程 `lifespan` 托管的 `NovaCD2CompatService`（默认关闭，WebUI 一键启停与热重载，默认监听 `0.0.0.0:19799`），与主服务共享 `CD2LinkCache` SQLite 缓存。
  - 移除 `/光鸭云盘/Media/`、`/光鸭云盘/test-end/` 与 `127.0.0.1:19799` 硬编码，支持自动同步所有整理方案的归档目录并叠加自定义前缀；原 `scripts/nova_cd2_compat.py` CLI 入口保留向后兼容。
- **内置 NovaEmby 播放路径分流代理（`app/nova_play_router.py` / `app/main.py`）**：
  - 新增 `NovaPlayRouterService`（受主进程 `lifespan` 托管，默认关闭，默认监听 `0.0.0.0:29991`，传入 `log_config=None` 避免干扰主进程日志级别），移除硬编码局域网 IP。
  - 支持自动同步所有 STRM 方案的 `emby_root`、`mount`、`nova_series_index` 作为光鸭直连前缀，命中走 NovaEmby 302 直链，其余（如 115 / `resource-tool`）原样透传；支持热重载与一键清空分流缓存。
- **Telegram 代理 WebUI 热配置（`app/telegram.py` / `app/proxy.py` / `app/main.py`）**：
  - 新增 `POST /api/telegram/proxy` 与脱敏展示 `describe_proxy()`，支持在 WebUI 保存或清空 HTTP CONNECT 代理并立即断开重连（无需重启容器）；未在 WebUI 覆盖时仍回退 `TELEGRAM_PROXY_URL` 环境变量。
- **CD2 光鸭挂载根路径去硬编码（`app/store.py` / `app/organizer.py` / `app/organizer_retirement.py` / `app/directory_clear.py` / `app/organizer_traffic.py`）**：
  - 新增 `guangya_mount` 全局设置（默认 `/光鸭云盘`，`POST /api/settings/guangya-mount`），统一驱动淘汰计划清理、同目录防并发保护、一键清空联动与流量默认路径。
- **STRM 本地挂载根目录与 NovaEmby 剧名索引 WebUI 化（`app/strm.py` / `app/main.py`）**：
  - 新增 `POST /api/strm/mounts` 管理已挂载的本地 STRM 根目录（Linux 容器自动识别 `/strm` 约定挂载点），无需强依赖 `STRM_OUTPUT_MOUNTS`。
  - `StrmSettings` 新增方案级 `nova_series_index`（留空回退 `STRM_NOVA_SERIES_INDEX`），WebUI 选 `NovaEmby` 时直接填写并做防重叠/可写校验。
- **WebUI 与单容器编排（`app/static/index.html` / `app.js` / `strm.js` / `Dockerfile` / `compose.yaml` / `.env.example` / `README.md`）**：
  - 侧边栏「直链缓存」升级为「NovaEmby 集成」，集中管理 CD2 直链兼容服务、播放路径分流代理与直链缓存列表。
  - `Dockerfile` 与 `compose.yaml` 暴露 `8080 / 19799 / 29991`，提供单容器即插即用 Compose 模板与接入文档。

#### 2. 自动整理链路 P0/P1 提速优化
- **单轮内 CD2 目录元数据缓存与精准失效（`app/organizer.py` `CachedDrive`）**：
  - 在 `scan_drive()` 生命周期内缓存 `children(refresh=False)` 与 `stat()`，剧集整理不再对分类大目录与父目录重复拉取；`mkdir` / `move` / `rename` 时精准失效对应目录，不跨轮缓存。
- **Step 间刷新结果复用 + 无字幕目录 0 RPC 快速跳过（`app/organizer.py`）**：
  - `apply()` 将 `move` 完成后 `refresh=True` 核验得到的目标目录快照复用于紧邻的 `rename` 步骤前核对，单文件减少 1 次强制回源刷新；
  - `archive_companion_subtitles()` 复用 `scan()` 已拉取的 `refreshed_parents` 源目录快照，无字幕文件及字幕子目录时 0 RPC 直接跳过。
- **同批剧集证据查询索引化与签名缓存（`app/store.py` / `app/organizer_lookup.py`）**：
  - 新增复合索引 `organizer_profile_state_source(profile_id, state, source)`，将 `sibling_series_evidence()` 改为索引范围查询并按 `(max_id, count)` 签名缓存解析结果，消除大历史库反复全表扫描与 `json.loads`。
- **只读 TMDB / AI 识别有界并发预取（`app/organizer.py`）**：
  - `scan()` 对独立电影及每个剧集子目录的首集以 `asyncio.Semaphore(4)` 并发预识别（异常透传至主循环精确记账与补核），同剧其余集在主循环命中 `series_cache`，CD2 移动仍保持串行安全落位。
- **不稳定文件定向复查 + 可配置稳定等待秒数（`app/organizer.py` / `index.html`）**：
  - `execute_run()` 稳定期结束后改用 `walk_targeted()` 仅复查不稳定文件所在目录，不再整轮二次 `walk`；新增 `stable_seconds`（0～300 秒，默认 30 秒）可在 WebUI 整理方案弹窗中按需调整。

#### 3. 新增测试与回归验证
- 新增 `tests/test_plug_and_play.py`（6 项）与 `tests/test_organizer_perf.py`（5 项），覆盖全部新增配置 API、内置服务启停与热重载、CD2 缓存失效、Step 快照复用、字幕跳过、证据索引缓存与定向复查。
- 相关模块 Python 回归与前端 `tests/test_clear_ui.cjs`（24 项）全部通过；所有旧环境变量与独立脚本保持向后兼容。

## v2026.12.05.18

### AI 识别 RAG 上下文提示增强（`memory_hints`）

- **Top-K 相似记忆注入（`store.py` / `organizer_lookup.py`）**：
  - 未达到直接跳过 AI 阈值（`≥ 0.78`）但存在中等相似历史记录（相似度 `0.35～0.77`）时，自动召回 Top 3 已通过 TMDB 核实的别名映射作为 `memory_hints` 注入 AI 请求，并在系统提示词中指导模型仅在明显为同一作品变体时采用，否则独立判断；无关新作品不附加，零额外 token 消耗。

## v2026.12.05.17

### 持久化片名/别名 RAG 记忆库与同目录 AI 推理去重

- **持久化识别记忆库（`store.py` / `organizer_lookup.py` / `organizer.py` / `main.py`）**：
  - 新增 `organizer_name_memory` 表，仅持久化保存已通过 TMDB 核实的别名/防和谐名映射（原始别名、规范键、媒体类型、TMDB ID、正式片名、年份与命中次数）；调用 AI 前优先做精确键与字符二元组相似度模糊召回并核验 TMDB 季集，命中后 0 次 AI 调用并记录日志。
  - 新增 `GET /api/organizer/memory` 与 `DELETE /api/organizer/memory/{memory_id}` 管理接口。
- **同轮目录级 AI 推理去重（`organizer_lookup.py`）**：
  - 同一目录下纯集号文件（如 `01.mkv`～`05.mkv`）在单轮扫描内共享已解码的目录片名线索，避免反复对同一目录名耗时推理。

## v2026.12.05.16

### STRM 今日/本月统计与 NovaEmby 路径前缀分流代理

- **STRM 今日/本月/总计统计（`strm.py` / `index.html` / `strm.js`）**：
  - `/api/strm` 新增按自然日、自然月及当前有效总计统计的 `stats` 与各方案分项统计；「STRM 生成」页面顶部新增今日 STRM / 本月 STRM / 当前有效总计卡片，并在方案行内展示明细。
- **NovaEmby 路径前缀播放分流代理（`nova_play_router.py`）**：
  - 新增轻量 HTTP 反向代理模块，对视频播放流按条目真实路径前缀分流：命中光鸭前缀直转 NovaEmby 走光鸭 CDN 302 直链，其余 115 视频流与所有常规接口原样透传给上游代理（如 `resource-tool` 自备网盘模式）。

## v2026.12.05.15

### 识别调用记录支持点击查看详细请求与返回结果

- **持久化调用详情（`store.py` / `organizer_lookup.py` / `main.py`）**：
  - `organizer_lookup_calls` 新增 `request_payload` 与 `response_detail` 字段（自动迁移，绝不保存令牌），记录 AI 原始回复（含推理内容）、超时/HTTP 错误详情及 TMDB 脱敏查询参数与响应摘要；新增 `GET /api/organizer/calls/{call_id}` 按需查询接口。
- **点击弹窗查看（`index.html` / `organizer.js` / `style.css`）**：
  - 「识别调用记录」每条记录支持点击打开「调用详情」弹窗，格式化展示元信息、请求参数与详细返回结果。

## v2026.12.05.14

### AI 设置支持自定义单次请求超时时间

- **可配置 AI 超时（`organizer.py` / `organizer_lookup.py` / `index.html` / `organizer.js`）**：
  - 「自动整理 → AI 设置」新增「单次 AI 请求超时（秒）」配置项（范围 5～300 秒，默认 30 秒）；`TMDB.ai()` 与 `TMDB.ai_disambiguate()` 按配置对每级 AI 独立计时，超时后自动顺次切换下一级兜底 AI。

## v2026.12.05.13

### 流量统计纳入剧集 OneMedia 提取次数

- **电影与剧集全量统计（`organizer_traffic.py` / `organizer.js`）**：
  - `onemedia_usage()` 新增 `onemedia_tv_reads`（剧集提取次数）与 `onemedia_reads`（总提取次数），前端「流量统计」展示为 `OneMedia 提取次数：总计（电影 · 剧集）`。

## v2026.12.05.12

### 洗版替换同步淘汰旧版本配套字幕

- **旧字幕同步淘汰（`organizer.py`）**：
  - 洗版通过并替换库内旧视频时，在归档新片配套字幕之前，先将归档目录中与被淘汰旧视频同名的各格式配套字幕一并移入淘汰目录根目录（沿用 `[任务ID]` 防重名后缀，避免与淘汰目录已有文件冲突，且不误伤同目录其他剧集/影片字幕），确保新片自带字幕顺利落位且不留孤儿旧字幕。

## v2026.12.05.11

### 正在执行整理的方案实时可视化看板

- **后端实时进度快照（`organizer.py`）**：
  - `ScanRun` 内存追踪当前阶段（扫描目录 / 续跑未完成任务 / 识别与规划 / 移动与重命名 / 同批补核 / 清理残留目录 / 等待文件稳定）、已发现数、当前文件与实时动作、状态计数及最近动态；`/api/organizer` 返回 `live` 实时状态与排队列表。
- **整理方案页实时看板（`index.html` / `organizer.js` / `style.css`）**：
  - 有任务运行或排队时在「整理方案」顶部自动展示实时可视化面板：含脉动状态头、4 步阶段进度条、当前文件/动作、5 项实时计数卡、最近实时动态、排队中方案提示及一键「停止任务」/「查看完整日志」入口；运行中自动 2 秒刷新。

## v2026.12.05.10

### 多格式外挂字幕本地化同步与方案删除接口

- **整理阶段字幕联动归档与改名（`organizer.py`）**：
  - 视频归档落位后自动扫描同目录及常见字幕子目录（`Sub`/`Subs`/`Subtitle`/`Subtitles`/`字幕`），支持 `.srt`/`.ass`/`.ssa`/`.vtt`/`.sub`/`.idx`/`.sup`/`.smi`/`.lrc` 多格式外挂字幕；按同名/前缀、剧集唯一集号及单电影目录规则匹配，保留语言与轨道标签并随视频最终名称（含光鸭 166 英文回退名）一起归档改名。
- **STRM 阶段多格式字幕下载到本地（`strm.py` / `store.py`）**：
  - 遍历归档目录时零额外列目录 RPC 识别配套字幕，通过 CD2 直链（回退支持 CD2 相对路径）流式下载至 `.strm` 同级本地目录（单文件上限 64 MB，覆盖文本及图形字幕），在 `strm_items.subtitle_state` 与 `artifacts` 中追踪指纹与 SHA-256，支持增量同步、CD2 字幕变更推送以及视频删除/洗版时自动清理本地字幕。
- **整理方案与 STRM 方案删除功能（`organizer.py` / `strm.py` / `main.py` / `organizer.js` / `strm.js`）**：
  - 新增 `DELETE /api/organizer/profiles/{profile_id}` 与 `DELETE /api/strm/plans/{plan_id}` 接口及页面「删除」按钮（带二次确认）；禁止删除运行中方案、最后唯一整理方案及仍被 STRM 方案绑定的整理方案，仅清理本地配置与历史记录，不删除云盘或本地已生成文件。

## v2026.12.05.9

### 修复 CD2 写入时间不同步导致自动整理卡住

- **先刷新直接父目录（`organizer.py`）**：
  - `Organizer.scan()` 在为子目录文件制定整理计划前，按直接父目录去重执行一次 `refresh=True` 强制刷新，同批同目录文件共用一次刷新，使用最新快照制定计划。
- **仅时间戳变化时等待稳定并沿用原记录续跑（`organizer.py`）**：
  - 移动尚未提交（`cursor == 0` 且非淘汰）前，若 `apply()` 刷新发现仅 `modified` 写入时间变化，且文件 ID、大小与 CD2 元数据返回的可信 SHA-1（40 位非全零 hex）全部一致，则将原整理记录置回 `waiting`（等待文件稳定），其余文件继续整理；稳定后复用同一记录完成单次移动归档。
- **保留真实变更保护（`organizer.py`）**：
  - 文件 ID、大小或 SHA-1 发生变化，或缺少可信 SHA-1 无法确认内容一致时，明确记录原因并转入 `review`（待核对），不执行移动；已提交移动结果不明时仍按原逻辑先核对源/目标位置。

## v2026.12.05.8

### 整理后残留父目录自动移走与洗版淘汰重名修复

- **整理后残留父目录自动移走（`organizer.py` / `index.html`）**：
  - 整理方案新增「整理后残留父目录移至（`processed_dir`，可选）」配置；待整理目录下的子文件夹在全部视频归档/淘汰且实时核查无剩余视频、无待核对记录及无进行中云端任务后，通过 CD2 `MoveFile` 移至指定目录。
- **洗版淘汰重名自动加稳定后缀与定向恢复（`organizer.py` / `organizer.js`）**：
  - 候选淘汰与旧版替换统一移入回收站根目录：名称空闲保留原名，同名但内容不同时自动在扩展名前追加稳定后缀 `[job_id].ext`（再冲突递增 `[job_id-2].ext`…），并同时检查源目录与回收站的大小写冲突。
  - 提交前持久化文件 ID、目标路径与进度，先源目录改名再用 CD2 `Skip` 移动，支持改名后重启与移动超时未确认场景按文件 ID 核对续跑并保住原有文件，日志记录原淘汰原因、冲突路径与最终路径。
  - `retry()` 与前端「重新识别」支持定向恢复因 `淘汰目录已存在同名文件` 卡住且尚未执行移动（`cursor=0`）的 `review` 记录，其余待核对记录保持原状态。
- **同批剧集复用已确认 TMDB 编号与 AI 超时定向补核（`organizer_lookup.py` / `organizer.py`）**：
  - 调用 AI 前，针对可解析集号但缺少可靠剧名的文件，查库复用同一整理方案、同一剧集子目录下已确认记录（`done`/`retired`）的唯一 TMDB 编号，沿用季集映射规则并向 TMDB 核验对应季集（0 次 AI 调用）；存在显式 `[tmdbid]`、混剧/邻集冲突或季集无法核实时自动回退原有识别流程。
  - 单条 AI 超时仅记当前条目待核对并继续处理后续文件；若同轮后续剧集补齐了同批识别依据，本轮扫描结束前自动对该 AI 超时且未移动的条目定向补核一次，并在日志记录依据记录号、复用 TMDB 编号与最终季集。

## v2026.12.05.7

### 多 AI 顺次兜底策略

- **多级 AI 服务配置与无缝迁移（`organizer.py`）**：
  - `OrganizerRecognition` 新增 `ai_providers` 列表（默认 3 级槽位，支持继续扩展至最多 10 级），自动迁移并兼容原有单 AI 配置，密钥在接口中严格脱敏且支持留空沿用。
- **仅不可用时顺次降级（`organizer_lookup.py`）**：
  - `TMDB.ai()` 与 `TMDB.ai_disambiguate()` 按第 1 → 第 2 → 第 3… 顺序调用；前级 AI 健康返回有效业务结果（含消歧返回 `null`）时立即停止，仅在超时、网络异常、HTTP 非 2xx 或不可解析响应时自动切换至下一级，并在识别调用记录中标明调用层级与服务名。
- **动态多 AI 设置界面（`index.html` / `organizer.js` / `style.css`）**：
  - 「自动整理 → AI 设置」默认提供第 1 级（主力）、第 2/3 级（兜底）配置卡片，支持「+ 添加 AI 服务」、上移/下移调整顺序与删除。

## v2026.12.05.6

### 光鸭错误 166 自动英文命名回退与续跑适配

- **保留上游错误码与操作名（`cd2.py`）**：
  - `DriveError` 与 `CD2.rpc_error()` / `mkdir()` / `rename()` 保留光鸭错误码（`166`）、上游错误详情及具体 RPC 操作名，仅当 `CreateFolder` 或 `RenameFile` 明确返回光鸭 `166`（「名称不可用」）时进入英文回退。
- **TMDB 显式语言与 `en-US` 英文标题查询（`organizer_lookup.py`）**：
  - `TMDB.request()` 支持显式传入 `language`（默认 `zh-CN`），新增 `english_title()` 查询官方 `en-US` 片名并缓存复用；同步优化 `ai_disambiguate` 提示词表述，兼容单条跨语种近似候选核验与多条同名消歧。
- **双阶段 166 英文回退、同剧目录复用与重命名续跑（`organizer.py`）**：
  - `CreateFolder` 触发 `166` 时，优先核对并复用同分类下已存在的 `[tmdbid-xxx]` 归档目录；否则替换为 TMDB `en-US` 英文目录名（保留分类、年份、`[tmdbid-…]` 与季目录），同剧多集自动复用。
  - `RenameFile` 触发 `166` 时，先以文件 ID 与大小核实移动已完成，直接从重命名步骤续跑（不重复移动），将文件名中的中文片名替换为英文并保留季集号与画质/版本信息，同步持久化最新归档路径以支持重启续跑。
  - 每个失败步骤最多自动回退 1 次；无可用英文名、冲突或回退仍失败时转入 `review`（待核对）并记录阶段、原名、备用名与上游错误，不阻塞其余任务继续归档。

## v2026.12.05.5

### 网盘防和谐命名专项强化与 TMDB 撞号修复

- **AI 防和谐混淆破解提示词强化（`organizer_lookup.py`）**：
  - 明确引导模型剥离单字母首字母分类前缀（含无空格紧贴写法），破解偏旁拆字、繁简同音字、拼音夹杂及符号/Emoji 谐音表意替换（如 `B 不为亻知的🥁🔟（2026）`、`C倉○🤮`、`DDA🐷崽`、`D鬥锣DA🦌2`），并禁止在输出 `title` 中保留 Emoji 或偏旁符号。
  - 当 AI 识别出剧集与集号但未给出季号（`season: null`）时，自动补全默认 `season = 1`。
  - 当 TMDB 精确片名无命中但搜索返回近似候选时，将 Top 6 真实 TMDB 候选交给 `ai_disambiguate` 做多选一裁决。
- **纯数字集号文件名解析（`organizer_rules.py`）**：
  - `parse_name()` 新增支持 `10 4K.mkv`、`01.2160p.mkv` 等纯数字集号 + 画质标签命名，直接提取集号与默认第 1 季。
- **带 `[tmdbid]` 防和谐目录撞号修复与同目录缓存优化（`organizer_lookup.py`）**：
  - 修复电影与剧集 TMDB ID 撞号时，因防和谐目录名与 TMDB 正式片名不同而报错的问题——新增按年份唯一消歧与 AI 二选一兜底。
  - `series_cache` 同步登记 AI 还原前的原始混淆目录名，避免同目录下数十集剧集重复调用 AI。

## v2026.12.05.4

### 内置识别引擎重构（借鉴 MoviePilot V3 核心设计）

- **MetaInfo 风格文件名与目录上下文解析（`organizer_rules.py`）**：
  - 自动剥离字幕组/发布组前缀（如 `[ANi]`、`【...】`）、尾部发布组 `-FRDS` 以及 `HDR`/`DoVi`/`Atmos`/`DDP`/`10bit`/`国粤双语`/`高码`/`Baha`/`NF` 等技术噪声。
  - 新增中英双标题拆分（分离中文主标题 `title` 与英文副标题 `en_title`），解决中英混排文件名无法命中 TMDB 的问题。
  - 扩展支持 `1x03-04`、连集 `第1-3集`、字幕组 `- 01 [1080P]`、特别篇 `SP/OVA/OAD`（归入 `Season 0`）及中文季号（如 `第二季`），并贯通父/祖父目录上下文补全标题、年份与季号。
- **TMDB 双语多候选打分 + 同目录剧集缓存（`organizer_lookup.py`）**：
  - 同时使用中文主标题与英文副标题检索 TMDB，按精确匹配、双语双重命中与年份 ±1 偏差回退综合打分择优，歧义冲突仍严格转人工核对。
  - 新增嵌套剧集目录级识别缓存（`series_cache`），同季多集共享首次核验通过的 TMDB 剧集身份，避免同一季拆分成多部剧并显著减少 TMDB/AI 调用。
- **AI 兜底提示词升级与 TMDB 多候选消歧**：
  - 优化 AI 识别系统提示词，支持还原网盘谐音/缩写/港台译名并同时输出标准中文名与英文原名（`en_title`），严格区分电影续集与剧集分季。
  - 新增 `TMDB 多候选消歧`：当 TMDB 返回多个同名/翻拍候选无法唯一确定时，将 Top 6 候选列表交由 AI 做“多选一”裁决，并强校验返回值必须在给定候选列表内以杜绝幻觉。

## v2026.12.05.3

### MoviePilot V3 松耦合协同与洗版保留

- 自动整理方案新增「整理模式」配置，支持三种运行模式：
  - **`builtin`（内置完整整理）**：保留原有完整识别、分类、重命名与洗版流程，完全向后兼容。
  - **`mp_wash`（MoviePilot V3 协同 · 仅洗版入库）**：由 MoviePilot V3 负责识别、分类与重命名（模板保留 `[tmdbid-{{tmdbid}}]`）并移入中间目录，本程序跳过 TMDB/AI 识别（0 识别调用），直接按现有 MediaTidy 评分规则执行洗版比对、归档移动、淘汰目录移入与淘汰计划清理；缺少唯一 TMDB 编号或季集号时安全转入人工核对。
  - **`external`（MoviePilot V3 外部整理）**：由 MoviePilot V3 直接归档，本程序不执行扫描移动，仅提供 CD2 连接供下游 STRM/流量统计使用，并继续为待整理目录提供自动清理防误删视频保护（同时不阻塞新转存任务）。
- 管理页「自动整理」方案编辑表单新增模式选择与 MoviePilot V3 配置指引，方案卡片按模式展示状态并自动控制操作按钮。

## v2026.12.05.2

### 界面与品牌升级

- 管理页面标题、浏览器标签页与头部品牌统一更名为「鸭妈妈」，并在标题旁展示当前版本号（支持 `APP_VERSION` 环境变量覆盖）。
- 基于 Swiss Ops Console 规范重构 WebUI 配色与视觉体验：采用高对比度 Slate 中性灰 + 翡翠青主色 + 语义化状态胶囊，支持 `@media (prefers-color-scheme: dark)` 自动深浅色切换，优化数据表等宽数字排版、侧边栏活跃态指示条与毛玻璃弹窗样式。

### OM 缓存与 OneMedia 低流量提取优化

- **OM 缓存解耦与清理**：
  - 文件级 `mediainfo` 按 `(hash_type, sha1, size)` 解耦复用，即使文件重新识别导致 TMDB / 季集身份变化，也能零流量复用已有媒体信息；同一 TMDB 作品的不同版本可复用共享海报、背景图、Logo 与 `tvshow.nfo`。
  - 去除内容寻址写入时的全量字节回读与热路径重复 SHA‑256 校验，新增 `gc_blobs()` 孤儿 Blob 垃圾回收与 `prune()` LRU 淘汰接口。
- **OneMedia 降流量与高提取率策略**：
  - `OneMediaProbe` 新增会话内稀疏 Range 内存缓存（避免 MKV/MP4 解析时的重复回读，0 重复光鸭下行流量）与 16 KiB 小读合并（大块读取零超额，严格受预算上限控制）。
  - 升级为常驻 NDJSON Worker 进程与 Keep‑Alive 连接池，消除批量探测时重复冷启动 `.NET` 运行时的开销；对瞬态 `502/503/504` 自动重试一次并返回脱敏诊断信息（`httpStatus`、`errorKind`）。
  - 放宽无音轨视频的 `mediainfo` 校验，并零额外流量补全 `AspectRatio`、`ChannelLayout`、`IsDefault`、`DisplayTitle` 字段。

### 单资源全链路光鸭直链流量审计

- `nova_cd2_compat.py` 与共享 `CD2LinkCache`（`links.sqlite3`）新增取链审计日志 `link_events`（自动保留 30 天 / 最多 10,000 条），记录每次 `GetDownloadUrlPath` 的光鸭路径、时间、缓存命中情况与脱敏 `User-Agent`。
- 「自动整理 → 光鸭读取流量」新增「单资源全链路光鸭直链流量审计」视图（`GET /api/organizer/traffic/resources`），支持按文件名/路径搜索与分页，逐资源核算「自动整理（0 B）→ STRM / OneMedia 精确读量 → NovaEmby 刷新取链核查」。

### 架构、性能与工程化

- 修复 `DirectoryClear` 在 `main.py` 与 `worker.py` 中重复实例化的问题，改为全局共享单实例。
- 主库 `state.sqlite3` 与 `om-cache/index.sqlite3` 统一启用 `PRAGMA synchronous=NORMAL` 与 `PRAGMA busy_timeout=5000`。
- 前端轮询改为按当前激活页面与 `document.visibilitychange` 可见性按需刷新，标签页切到后台时自动暂停空转请求。
- 新增 GitHub Actions CI（`.github/workflows/ci.yml`），自动运行 Python 单元测试与前端 UI 测试。

## v2026.12.05.1

本次版本覆盖 `d40f68d` 之后的 Telegram 监听修复、CD2 自动整理、STRM 生成和 NovaEmby 播放缓存。

### Telegram 监听与转存

- 已启用的群组和频道也会处理当前登录账号自己发出的分享。正文里的直接链接、隐藏超链接和 URL 按钮可以从同一条消息识别，带 emoji 的标题也能按 Telegram 的链接边界准确提取。
- 实时消息、消息编辑和在线补查共用去重。补查被断线中断时会恢复监听，日志记录来源、消息编号、入队和重复结果。补查覆盖在线窗口内的新消息。
- 延续原有转存限制。单分享默认 200 GB，按北京时间计算的每日额度默认 1 TB。手动添加和 Telegram 分享共享额度，重复的手动提交在转存记录里显示来源和原任务编号。

### 光鸭自动整理

- 通过 CD2 扫描待整理目录，并在光鸭网盘内创建分类目录、移动和重命名文件。支持多个可复制的方案，分别设置目录、扫描间隔和规则，提供立即开始、停止、只读预览和整理日志。
- 可同步 MediaTidy 识别、命名、评分和 TMDB 覆盖订阅，支持导入生效规则和多级分类模板。AI 与 TMDB 使用独立的共享设置页，可按方案和任务核对调用记录。
- 首次入库直接归档。已有同一电影或同季同集的版本时，才按启用的洗版规则比较版本。新版本确认归档后移动被替换的旧版，明确未通过洗版的候选也移入淘汰目录，日志记录原因。
- 淘汰计划清理可设置北京时间和保留天数。清理前逐项核对本方案确认移入淘汰目录的文件，再使用光鸭回收站操作。新建或复制方案时默认暂停此计划。

### STRM、OneMedia 与流量

- STRM 是独立任务。支持手动生成、定时扫描，以及 CD2 消息监听加定时补扫。可在容器内选择已挂载的本地输出目录，保留归档分类层级。`.strm`、`.nfo`、媒体流 JSON 和 TMDB 图片均写入本地硬盘。
- OneMedia 默认关闭。开启后通过 CD2 签发的直链读取有限的视频片段，单视频上限可配置，默认 5 MiB。成功时写出神医可用的媒体流 JSON，超限、超时和信息不足会记录原因并保留 STRM。现有有效 JSON 可复用，封面和剧照来自 TMDB。
- OM 缓存用 SQLite 索引光鸭资源的 SHA‑1，NFO、媒体流 JSON 与图片素材在本地按内容去重。支持按名称、TMDB 号和 SHA‑1 查询，同一媒体可保留多个版本。完整命中时可复用已有资料并生成指向当前归档路径的 STRM。
- 「光鸭读取流量」单列今日和本月的 OneMedia 实际读取字节，沿用现有清零设置。页面同时显示 CD2 光鸭读取估算和 CD2 目录元数据。

### Emby、NovaEmby 与播放

- Emby 增量通知默认关闭。开启后按实际变更的 STRM 路径发送通知，并核验媒体库的截图、片头检测等设置及本地媒体信息。
- NovaEmby 模式在剧集 STRM 生成后更新剧名索引，只刷新对应剧集。目标媒体库使用只读元数据并关闭扫描修复，刷新使用本地 STRM 和附属文件。
- NovaEmby 通过独立的 CD2 兼容服务取得光鸭 CDN 的 302，覆盖 `Media` 和 `test-end` 两个目录。同一片源成功取链后缓存 5 分钟，短时间内的后续请求可复用。管理页提供命中次数、到期时间和清空操作。

### 升级要点

- 保留已有 `/data`、STRM 输出和剧名索引挂载。CD2 消息监听需令牌具备「推送消息」权限。只使用手动或定时扫描时，按对应方案授予目录读取权限。
- 使用旧版 sbtg2cloud 302 播放入口的客户端改连 NovaEmby 的播放地址。新版镜像提供 CD2 兼容服务，管理端保留「直链缓存」。可从旧 Compose 移除独立 302 的播放端口和 `EMBY_PROXY_*` 设置。
- Docker 镜像随 OneMedia 运行库保留原包附带的许可证文件。
