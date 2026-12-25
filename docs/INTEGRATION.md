# 接口证据与实现边界

核实日期：2026-10-19。没有复制第三方库代码到产品，`.research` 仅是本地调研缓存，不包含在 Docker 镜像中。

## Telegram

- [官方申请应用凭据](https://core.telegram.org/api/obtaining_api_id)
- [官方扫码流程](https://core.telegram.org/api/qr-login)
- [Telethon qr_login 与两步验证](https://docs.telethon.dev/en/stable/modules/client.html#telethon.client.auth.AuthMethods.qr_login)

使用单个用户会话，`catch_up=False`，关闭 SDK 自动重连。连接和鉴权检查完成后才开启接收；初始化失败后即使底层连接仍打开，也会先断开再重新初始化。启用聊天的 NewMessage、MessageEdited 与在线补查共用正文、文本超链接和 URL 按钮提取及去重流程。补查时间窗以在线起点、启用时间和最近 5 分钟中最晚者为准，不回扫旧消息或补抓离线消息。回调按钮和需要机器人交互的链接不自动操作。日志仅记录消息编号、来源、处理入口、入队和去重结果，不记录正文、分享 URL 或凭据。

连接关闭时，Telethon 可能取消正在进行的请求。监听循环捕获这种请求取消并重新连接，服务关闭发出的取消信号正常结束监听。正文带 Telegram URL 实体时按 UTF-16 偏移取精确链接，避免把紧接的说明拼进分享 ID。成功补查定期记录来源和消息数，空结果也可用于核对监听是否仍在运行。

消息来自已启用的群或频道时，同账号在其他设备主动发出的分享也进入链接识别及全局去重。实时监听、编辑事件和在线补查使用相同规则。

## 光鸭

主证据为[官方当前前端](https://www.guangyapan.com/static/js/index.b1e7c5bb.js)；交叉参考 [ChenyangGao/guangyapan](https://github.com/ChenyangGao/guangyapan/blob/main/guangyapan/client.py) 和 [DDSRem-Dev/guangyaclient](https://github.com/DDSRem-Dev/guangyaclient/blob/master/guangyaclient/client.py)。其中旧版第三方字段与当前网页不同，以官方网页为准。

| 功能 | POST 地址/参数 | 已核实返回/行为 |
|---|---|---|
| 扫码 | `account.guangyapan.com/v1/auth/device/code`，`client_id`、`scope=user` | `device_code`、`verification_uri_complete`、`expires_in`、`interval` |
| 授权 | `account.guangyapan.com/v1/auth/token`，device_code grant | 未授权时 HTTP 400 + `authorization_pending`，不是终止错误 |
| 续期 | 同 token 接口，refresh_token grant | 更新并保存 access/refresh token |
| 列目录 | `api.guangyapan.com/userres/v1/file/get_file_list` | `parentId`，page 从0开始；`data.list`；`resType=2` 为目录 |
| 分享令牌 | `/userres/v1/get_share_access_token` | `{shareId, code}` → `data.accessToken` |
| 分享总大小 | `/userres/v1/get_share_summary` | `{shareId, needFileNum:false}` → `data.totalFileSize`，单位字节，包含子目录 |
| 分享列表 | `/userres/v1/get_share_page_files_list` | `accessToken,parentId,pageSize,cursor`；`data.list,hasMore,cursor` |
| 转存 | `/userres/v1/restore_share` | `accessToken,fileIds,parentId` → `data.taskId` |
| 进度 | `/userres/v1/get_task_status` | `taskId`；`data.status=2` 完成，`3` 失败，终态 `detail.code!=0` 同样失败 |

匿名验证完成：扫码请求正常返回；未扫码轮询返回 HTTP 400 / authorization_pending。未将匿名设备码或二维码保存到项目。

原账号重新授权时，只有新旧授权响应的 `sub` 均为非空、首尾无空白且完全一致的字符串，才沿用原有账号绑定。续期响应省略 `sub` 时保留已有身份，明确冲突时暂停并要求重新扫码。换号或扫码身份无法核实时隔离旧绑定，不能依靠目录名称或 ID 判断账号。

授权失效时暂停转存。尚在准备阶段的任务保留排队状态和重试次数，已有任务号的只跟踪原回执。提交结果不确定的任务仍需人工核对，重新扫码不会批量重试历史失败记录。CD2 挂载授权独立管理。

分享大小限制（2026-11-17）：[官方 Drive Skill 1.0.2](https://gyp.guangyapan.com/guangyapan_drive/guangyapan-drive-1.0.2-bundled.zip) 的 `getShareSummary` 使用上述摘要接口；已通过部署环境只读请求确认 `totalFileSize` 为整数字节数。监听和手动任务在转存前共用此检查，不调用下载准备接口，不逐层遍历分享。WebUI 的上限以正整数 GB 保存为 SQLite 设置 `share_size_limit_gb`，默认 200；提交前再核对当前上限。超限标记 `discarded`，大小字段缺失或异常则停止转存；已取得云端回执的任务仍只轮询原任务。限制依赖光鸭返回的摘要，不代表实际下载流量或后续 FFprobe 消耗。

用户部署环境只读诊断确认（2026-10-19）：普通空目录的 `file/get_file_list` 返回 HTTP 200，`data` 为 `{}`，没有 `total` 或 `list`；非空目录返回 `data.total` 和 `data.list`。仅对普通目录列表接受空对象，不推广到分享游标接口或未知的非空响应结构。已加入空子目录递归核对及旧临时空目录重试的回归测试。

真实账号尚待验证：扫码授权成功、授权续期、分享提取码、文件夹全量转存、失效链接/空间不足、服务端同名冲突。后台状态未知或回执缺失时不判成功。

## 删除接口（2026-10-19）

[官方 OpenAPI v1.3 文档](https://ossdata.guangyapan.com/doc/guangyapan_openapi_cn.md) 未列出网盘文件删除 API；`delete_upload_task` 是取消上传任务，不能代替文件删除。文档中的 `get_info_by_task_id` 用于上传结果，不能假设返回分享转存后的目标 ID。

官方网页 JS 的删除调用及 [ChenyangGao/guangyapan 的 fs_delete](https://github.com/ChenyangGao/guangyapan/blob/main/guangyapan/client.py) 对应 `POST /userres/v1/file/delete_file`，请求 `{"fileIds":["自己网盘的文件或目录ID"]}`，返回 `data.taskId`。普通目录移入回收站；对已在回收站内的对象再次调用可能永久删除。因此实现不自动重试删除请求（包括 401），只轮询已知任务 ID，未知回执人工核对。

转存直接使用用户指定 `parentId`，不再创建中间目录。启用清理时，比较转存前后的目标 ID，并按分享顶层名称、类型、大小定位新增资源；已有同名项、合并或非唯一匹配不自动清理。源分享 ID 不作删除目标。历史缺少成功时间时按任务创建时间判定到期；新旧任务统一使用配置的 5～600 分钟等待时间（默认 60 分钟），但需先选定实际目标 ID。接口仅完成模拟删除测试，没有在开发阶段实际删除账号数据。

新增 `completed_at` 与清理字段通过 SQLite 增量迁移；原记录成功时间保留为空，不伪造。清理状态与转存状态分离，删除失败不修改成功去重记录。`deleting` 启动恢复为 `uncertain`，不会重发；成功后未能记录快照的任务停止清理。

**光鸭原生请求按接口计数，CD2 独立调度。** CD2 光鸭挂载、内置兼容转发和经过原 CD2 时钟的分段读保留本机 200 毫秒发送间隔。原生 API 不扣减这部分额度，不设跨接口总预算。

光鸭原生调度参考 [OpenAPI v1.3 第 10 章](https://ossdata.guangyapan.com/doc/guangyapan_openapi_cn.md) 的出口 IP 限频表。当前客户端的域名和路径与 OpenAPI 不同，按对应操作映射。列目录、查任务各 5 次/秒，查详情、建目录、移动、改名、取链各 2 次/秒。每个接口按上限的 90% 均匀发送，同接口连续发起至少间隔 1/4.5 或 1/1.8 秒，同时校验滚动一秒的硬上限。复制、回收、分享、转存和认证接口没有对应的公开数字，仅按固定名称统计，设备授权遵守返回的轮询间隔。一个实例内的所有原生调用共用同一个 Cloud 客户端，无法约束同一出口 IP 上的其他应用。

调度锁不跨 HTTP 请求或限速等待。后台发出前让路播放，429 仅对当前接口退避，5xx 保留服务级退避，至少 60 秒并尊重原有 Retry-After 处理。统计在发送前的身份复核通过后记账，按实际放行次数计算。近 60 秒均值为次数除以 60，峰值取各放行时刻向前一秒内的最大次数。限速等待是已放行请求等待自己接口额度的累计秒数，并发等待可重叠，单独记录服务端退避。

**CD2 兼容路径。** 自动整理读取光鸭目录时，若 CD2 恰好列出 100 项或较已知大目录减少至少一半，使用已核实的 CD2 目录 ID 从光鸭第 0 页起每页读取 100 项。每页复核当前账号，使用已有后台队列让播放先行。总数必须稳定，成员 ID 唯一，父目录一致，CD2 已列出的成员必须全部匹配。无总数的响应不能证明目录为空。

补页只提供发现和规划依据。断点保存的目录 ID 必须与补出的目录相符。大包模式把仅原生可读的条目记入只读索引，受影响的子目录先持久化复查记录，再移出当前扫描游标。复查从当前源根目录重新定位，按父子关系、目录 ID 和账号绑定，重新比对原生清单与 CD2 文件身份。只读预整理不能产生可执行计划。写入侧不接受只在原生清单中出现的文件，补出的目录需通过独立 CD2 身份核对后才能使用。不可用原生清单替代 CD2 回执、洗版双端核对、空目录检查或 STRM 删除证明。

**指定断点的限定补录**默认关闭。仅管理员封存的任务、账号、挂载、根目录和文件清单可使用原生补建归档目录、移动和改名。CD2 核对两端最深可见祖先、账号及可见文件，光鸭逐文件核对详情与即时分页。任何可见身份冲突均阻止该文件写入。清单不授予覆盖、删除、洗版或扩大范围的权限。

同批最多 4 条未执行记录，要求源目录与目标目录一致、作品和季号一致、集号与指纹互异，临时落点和最终名称均无冲突。提交前重新读取两端清单，在一笔事务中逐条比对原记录并登记意图。只有同一批、同一轮可以共享移动任务查询结果。未收到任务号时只查落点。改名前需核实源端已移出、目标端文件身份和父目录正确、最终名称未占用。中断后重新核对两端。批次成功不等于各成员归档成功，每个文件单独确认才交给 STRM。原生补录与回执查询排在播放之后，共用各自接口的发送间隔和退避。

### 光鸭原生整理

内置方案显式启用 `guangya_native` 时，服务端绑定当前光鸭账号、挂载和两端目录，原生权限与限定补录清单互不继承。扫描按父目录 ID 从头分页，比对总数、父子关系、唯一 ID 和规范化名称。原生 GCID 对应现有光鸭类型 3 指纹。115 和未启用的方案保持原来的类型和访问方式。

光鸭根目录的直接成员可能省略 `parentId`。仅在已绑定账号、明确查询根目录且无相反祖先信息时接受省略，选中的源和归档目录仍须逐项通过原生详情核对。子目录缺少父 ID 时停止核验。

普通入库复用补录的意图登记和回执逻辑。移动后核实源端已移出的完整清单可供本次改名和同目录下一项使用，最长 10 秒，下一项须通过实时详情、时间、大小和 GCID 复核。清单缺项时重新拉取。仅同一新提交且已确认任务号的移动可以复用 10 秒内核验过的目标父目录，落点详情仍须核对完整路径和祖先 ID，改名之前再刷新目标清单。续跑不携带这些凭据。洗版移动可能改变 ctime，原始快照保持不变，单独保存已核实落点的时间，供下一步核验。只在同一次写入锁内复用刚刚读完的目标目录。补建、移动、改名前持久化操作，丢失响应后按任务号或落点复查。授权变化、未确认落点、同名或近似名称冲突均阻止继续写入。

回收按源文件和归档保留版本分别核验。清单与详情必须在账号、完整路径、祖先 ID、文件 ID、大小和 GCID 上一致。两份证据均由光鸭提供。洗版先核实新版本已落地，再回收旧版，仍被其他版本使用的字幕保留。手工丢弃和非影视片段只回收已核实的对象。发送前锁定待回收的文件 ID，复核计划、清理占用和优胜者代次，写入回收记录。未收到任务号时保留原操作待核对，不自动重发删除。

原生扫描发现的空目录先与视频共用 128 项待移动队列，视频优先，出队后登记到持久化回收队列。只处理源根目录以内的子目录。提交前验证账号、范围、祖先链、父级清单、目录 ID 和两次空清单，转存目标、未完成文件和清理占用均可阻止提交。最终空清单核验后等待达到 10 秒仍未发出请求时放弃提交。只有成功回执才能触发上一级检查。

原生归档成功后交给已关联的 STRM 方案，读取归档不要求待整理源目录仍存在。新方案无需 CD2 登录。已有身份绑定的方案在切换读取方式时只接受两端均可验证的相同根目录 ID。已生成的 STRM 因清单缺失受到保护。原生 OneMedia、字幕下载、起播补读和已开启的同播复制均复核文件身份，签名链接不写入索引。播放入口的调用令牌和授权范围独立校验。

参见[原生归档与洗版回放](benchmarks/2026-12-26-guangya-native.md)及[本轮百集调度对照](benchmarks/2026-12-26-guangya-series.md)。

## 安全与运行模型

### NovaEmby 直链缓存

内置 NovaEmby CD2 兼容入口将归档范围内的 `GetDownloadUrlPath` 交给同一取链模块。Go 入口经回环端口调用 Python，Python 入口直接调用。只缓存无需附加请求头、主机为 `*.guangyacdn.com` 的 HTTPS 直链。缓存键分别绑定取链方式、上游、调用凭据和规范化的请求，原生模式还绑定当前光鸭会话标识、文件 ID 和指纹。NovaEmby 负责用户授权和 HTTP 302 跳转。

默认通过 CD2 取链。可选光鸭原生模式使用已生成的 STRM 索引和当前登录会话，向 `https://api.guangyapan.com/nd.bizuserres.s/v1/get_res_download_url` 提交 `fileId`，与其他原生取链请求共用该接口的配额和退避。接口参考 [OpenList v4.2.10 光鸭驱动](https://github.com/OpenListTeam/OpenList/blob/v4.2.10/drivers/guangyapan/driver.go)。缺少唯一索引、令牌不符或账号变化时拒绝签发。独立脚本保持原有 CD2 逻辑。

内置服务按显式到期时间和原生返回的 `urlDuration` 计算缓存期限，预留至多 60 秒，未知时缓存 5 分钟。空闲 90 秒后复用时，YaMM 向验证过的 CDN 主机发起单字节 Range 检查，禁止跟随跳转。收到 401、403、404 或 410 时丢弃旧链接，重新取链一次。清空缓存会阻止在途请求回填旧记录。详见[取链及预取流程](PLAYBACK.md)。

完整签名响应只保存在本地专用缓存和播放器响应中。管理页请求记录显示路径、时间、来源、耗时、处理结果和固定原因，隐藏签名与凭据。成功的预取单独计入取链记录，播放统计仅记录前台取链。刷新管理页只读本地数据。

云盘账号和资源 API 请求固定发往 account/api.guangyapan.com，分享主机和路径严格校验。管理 API 要求同源及自定义请求头，拒绝跨站请求。页面使用 textContent 展示频道和服务数据，CSP 限制脚本来源。此机制不代替身份认证，局域网其他可访问端口的设备可管理该服务。

单进程 asyncio + 单消费者，SQLite WAL 持久化；`submitting` 在发出写请求前落盘，得到云端 taskId 后切换 `submitted`。仍存在服务端已接受但本地未保存回执的窗口，此时保守转为 `uncertain`，由用户核对，无法承诺跨云服务 exactly-once。

一键清空使用独立的 directory_clears / directory_clear_parts 持久化预览与批次状态，每批最多 100 个目标 ID。保存目录自身不作为删除目标。工作循环共享操作锁，清空与转存、自动删除串行执行；删除提交中断恢复为 uncertain，不自动重发。
