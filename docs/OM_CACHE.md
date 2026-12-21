# 独立 OM 缓存服务

`yamm-om` 是一个可独立运行的 Go 程序。其他整理客户端只需要光鸭提供的哈希类型、SHA‑1 和文件字节数，就能查询已确认的 TMDB 身份、归档分类资料和可用素材。服务只访问自己的 OM 目录，无需 YaMM 主数据库、CD2、TMDB 或云盘令牌。

## 选择使用方式

| 用途 | 配置 |
| --- | --- |
| 只使用 YaMM 本地库 | 首次运行不设 `YAMM_OM_URL`，或在「远程设置」选择「仅本地」 |
| 仅供其他程序查询已有 OM 库 | 设置 `YAMM_OM_TOKEN`，启动服务时加 `-read-only`，`-dir` 指向现有 OM 缓存目录 |
| 新建可回填的共享库 | 使用下面的 Compose 覆盖文件，给共享库分配独立目录 |
| 在另一台 VPS 运行独立服务和管理页面 | 使用 [compose.om-server.yaml](../compose.om-server.yaml)，为每个使用者签发独立 API Key |
| 其他 YaMM 实例接入已有服务 | 在 WebUI 配置服务根地址和一个 API Key，或在 `compose.yaml` 中设置 `YAMM_OM_URL` 和 `YAMM_OM_TOKEN`。默认可查询并回填 |

只连接可信的共享库，跨主机时使用 HTTPS。客户端使用上游身份参与分类，素材会写入媒体库。服务端会校验格式和内容一致性，但无法独立确认某部影片的真实身份或第三方客户端的入库结果。不要把密钥附到 URL、日志或版本库。

## 在独立主机部署服务端 WebUI

独立服务默认使用 `jjjjmo/sbtg2cloud:om-latest`，YaMM 主程序使用 `jjjjmo/sbtg2cloud:latest`。单密钥和按需回填要求两端均升级。升级前备份数据库和素材，并暂停旧客户端，避免旧客户端继续向旧服务发送历史记录。旧版 `om-v1.4.0` 仍使用双密钥协议。

1. 在项目外创建仅部署账号可读的配置文件，例如 `/etc/yamm-om/service.env`，设置权限为 `0600`。分别运行两次 `openssl rand -hex 32`，把两个不同的值填入 `YAMM_OM_TOKEN`（预设业务 API Key）和 `YAMM_OM_ADMIN_TOKEN`（仅供管理）。每个密钥至少 24 个可见 ASCII 字符。
2. 在项目根目录运行以下命令。默认数据目录为 `./om-server-data`，可用 `YAMM_OM_DATA` 修改。若改用其他 `PUID`、`PGID`，相应调整目录所有者。单独使用此 Compose 文件，无需启动 YaMM 或 OneMedia。

```sh
install -d -m 0700 -o 65532 -g 65532 ./om-server-data
docker compose --env-file /etc/yamm-om/service.env -f compose.om-server.yaml config --quiet
docker compose --env-file /etc/yamm-om/service.env -f compose.om-server.yaml pull
docker compose --env-file /etc/yamm-om/service.env -f compose.om-server.yaml up -d --no-build
curl -fsS http://127.0.0.1:8091/healthz
```

如需从当前代码构建，可设置 `YAMM_OM_SERVER_IMAGE=yamm-om:local`，跳过 `pull`，使用 `up -d --build`。

3. 容器默认只映射到宿主机的 `127.0.0.1:8091`。可通过 `YAMM_OM_PORT` 修改宿主机端口。将管理端放在 Tailscale 内时，可在已加入网络的服务器执行 `tailscale serve --bg --tcp=8091 tcp://127.0.0.1:8091`，用 `tailscale serve status` 查看状态。右侧端口须与宿主机映射一致。只给管理员设备授予此端口的网络访问权限。如需停用，执行 `tailscale serve --tcp=8091 off`。
4. 在已获准的设备上打开 `http://<服务器的 Tailscale IP>:8091/`，用管理令牌登录。管理页面仅在当前页面内存中保留令牌。进入「用户管理 → 新建用户」，新用户默认读写。每人仅签发一个 API Key，只展示一次。可将指定用户设为只读、设置过期时间、停用或撤销。重置密钥会使原密钥失效，保留当日用量。
5. 公网只需业务 API 时，可使用 [Nginx 配置示例](yamm-om-api.nginx.conf)。替换域名、证书路径和回环端口，放到 Nginx 的 `http` 配置中，执行 `nginx -t` 后再重载。仅放行对外 HTTPS 端口。示例按方法和路径允许权限检查、查询、上传清单和素材传输，其他请求包括首页、管理 API 和健康检查均返回 404。客户端填写服务根地址，如 `https://om.example.com`。

如果已有多个服务通过 TLS SNI 共用 443，示例中的监听地址改为 `listen 127.0.0.1:8443 ssl;`，在现有入口将 OM 域名的 TLS 流量转发到 `127.0.0.1:8443`。客户端地址不变。不要将公网入口直接转发到完整的管理服务端口。

### 限额与日志

| 项目 | 默认值 | 计数方式 |
| --- | --- | --- |
| 查询 QPS | 5 | 每位用户在最近一秒内发起的指纹查询 |
| 写入 QPS | 2 | 每位用户在最近一秒内提交的清单，含补齐素材后的再次提交 |
| 素材下载、上传并发 | 4、2 | 单独限制正在传输的请求数，每项可设为 1 到 8 |
| 每日查询额度 | 0，表示不限 | 每个获准的指纹查询计一次，含未命中。权限检查、被限流的请求、清单和素材传输不计入。用量保存在 SQLite，按北京时间零点重置 |
| 全局 QPS | 0，表示不限 | 覆盖所有用户的业务请求，含预设 API Key。预设密钥不受个人额度限制，请给各用户分配独立密钥 |
| 请求日志 | 最近 200 条 | 可设置 0 到 2000 条。0 关闭记录。请求日志与运行统计仅在内存中保留 |

用户的查询和写入 QPS 分别可设为 1 到 10000。通过 `/api/om-cache/clients` 读取或创建用户，使用 `PATCH /api/om-cache/clients/{id}` 调整权限和额度、`POST /api/om-cache/clients/{id}/reset` 更换密钥、`DELETE /api/om-cache/clients/{id}` 撤销。管理页面还使用 `/api/om-cache/admin/` 下的状态、缓存条目、日志和设置接口。所有管理请求都需要管理令牌。

## 在 YaMM 管理共享库

1. 打开「自动化流水线 → OM 缓存中心」（`#om-cache`）。本地库可组合搜索媒体资源名称、TMDB 号和 SHA‑1，每页 25 个版本。原有缓存记录和 STRM 生成日志均保留。
2. 点击「远程设置」，选择「远程读写」，填入服务根地址（如 `https://om.example.com`）和该用户的 API Key。只需查询和下载时可选择「远程只读」。点击「测试连接」会验证权限并显示总耗时，不上传数据。
3. 保存后立即生效，配置保存在本地状态库中。请保护状态库及备份。地址相同时留空可保留原 API Key，地址改变需重新输入。页面设置优先于环境变量，选择「环境变量」可恢复沿用容器配置。
4. 升级后沿用原读取密钥，旧的单独写入密钥失效，部署环境可移除 `YAMM_OM_WRITE_TOKEN`。已有用户和 WebUI 保存的连接保留原只读或读写设置。环境变量接入默认读写，如需只读请在服务端或 WebUI 明确设置。旧版历史同步入口、接口和旧回填队列均停用。

顶部命中率按本次启动后的自动整理指纹查询计算。已有本地身份计为本地命中，即使远程补齐了部分资料。仅由远程返回身份计为远程命中。未获得身份计为未命中，包含无法连接远程库的情况。手动检索和测试连接不参与统计。列表的 STRM 命中次数按文件累计，服务重启后仍保留。

### 给其他客户端签发令牌

可写服务设置 `YAMM_OM_ADMIN_TOKEN` 后，管理员可在服务端 WebUI 签发或撤销用户密钥。管理令牌必须与业务密钥不同。服务端数据库仅保存签发密钥的 SHA‑256 摘要。管理 API 仅限内网时，请直接使用内网管理页面，公网业务地址不提供用户管理。

### 通过 Compose 新建共享库

1. 选用包含 `/usr/local/bin/yamm-om` 的镜像。若从当前源码构建，执行 `docker build -t yamm:om-local .` 并在 `.env` 中设置 `YAMM_OM_IMAGE=yamm:om-local`。覆盖文件会让 YaMM 和 OM 服务使用同一镜像，未指定时使用 `jjjjmo/sbtg2cloud:latest`。
2. 运行 `openssl rand -hex 32`，把随机值填入 `.env` 中的 `YAMM_OM_TOKEN`。两端用同一业务密钥查询和回填。
3. 设置 `YAMM_OM_DATA` 为共享库的独立目录，默认 `./om-shared`。提前创建并授权给 `PUID:PGID`，默认 `99:100`。不要把它指向 YaMM 正在写入的本地库。
4. 在项目目录执行以下命令。

```sh
docker compose -f compose.yaml -f compose.om.yaml config --quiet
docker compose -f compose.yaml -f compose.om.yaml up -d
docker compose -f compose.yaml -f compose.om.yaml ps
```

默认只在 Compose 网络内提供 `http://om-cache:8091`，没有映射到宿主机端口。YaMM 可以在共享库短暂不可用时独立启动。切换到「仅本地」会保留本地素材和待回填记录。

### 单独运行与只读兼容

在 `dataplane` 目录使用 Go 1.23 构建，不需要 Python 或 OneMedia 运行时。下例假定已在环境中单独设置 `YAMM_OM_TOKEN`。

```sh
go mod tidy
CGO_ENABLED=0 go build -o ./yamm-om ./cmd/yamm-om
unset YAMM_OM_ADMIN_TOKEN
./yamm-om -read-only -dir /data/om-cache -addr 127.0.0.1:8091
```

`-dir` 下包含 `index.sqlite3` 与 `assets/`。只读访问现有库必须显式传 `-read-only`，要求当前版本的 SHA‑1 主键及分类资料表。只读服务会从返回的清单中排除标为未完成的媒体信息，保留身份、NFO 和图片。补齐后下次查询即可获取完整清单。对正在使用的 WAL 库需能读取相应的 `-wal` 与 `-shm` 文件。迁移时使用一致的 SQLite 备份和对应素材，勿单独复制运行中的主文件。新建可写库使用单独目录。

## YaMM 的命中与回填顺序

- 自动整理先查本地指纹。资料不足才向共享库查询。同一指纹并发查询会合并。完整命中可跳过 TMDB 识别，仍检查文件名中的显式编号、季集、人工记忆和归档规则。手动要求重新识别时绕过缓存身份。
- STRM 先确定本次归档的身份。类型、TMDB ID、季、集列表均一致才导入素材。保留校验通过的本地素材，只下载本地缺少或损坏的部分，按 SHA‑256 去重。使用本次归档路径生成 STRM。启用探测且命中媒体流 JSON 时无需 OneMedia 读取视频。
- 未完成的媒体信息可在本机使用，回传时会从素材清单中排除。补齐后沿用原有贡献资格和有效期，不上传本机的未完成标记。
- 远端未命中、超时或校验失败时沿用本地流程。元数据查询超时 3 秒，网络错误后暂停新查询 15 秒。单条资源的素材导入限时 20 秒。本地已有资料优先，「OM 缓存中心」展示本地条目。
- 遇到 HTTP 429，YaMM 读取 `Retry-After`（秒数或 HTTP 日期）与 `X-OM-Limit-Scope`。等待不超过一秒时，当前步骤最多原地重试一次。较长的等待时间按服务地址和凭据保存在本地库，重启后继续生效。仅受限操作暂停，查询额度用尽时本地命中和后台回填仍可继续。全局限流会暂停所有远程业务操作。可在「OM 缓存中心」查看剩余等待时间。
- 只有本地无此指纹、共享库明确返回未命中、自动整理确认入库成功这三个条件同时满足时，YaMM 才将该文件加入回填队列。本次归档随后生成的 STRM 素材可再补齐一次。历史库、独立生成 STRM、手动查询、未确认回执、淘汰、超时、鉴权失败和限流均不会新建回填任务。不会上传原始视频、本地路径或 STRM 指针。
- 回填按服务地址、用户密钥和完整指纹隔离，有效期 24 小时。网络错误从 15 秒逐步退避至 30 分钟，重启后继续。切换账号不会继承其他账号的队列。身份冲突保留两侧原记录并告警。已确认记录只允许原贡献用户补齐缺失内容，其他用户不能覆盖。

## 独立媒体信息缓存（P1）

本机和服务端的 `index.sqlite3` 新增 `om_media_cache` 表。每条记录按
`(hash_type, sha1, size)` 精确匹配，类型 2 为 115，3 为光鸭，大小以字节计。
SHA‑1 统一为小写，拒绝全零、无效值和首尾摘要类型 10。两个网盘即使摘要和大小相同也分别存储。
调用方须在导入前确认文件指纹与神医记录属于同一原片。转换器只能核对声明的大小和结构，不能从 JSON 证明原片身份。

* `OMCache.import_shenyi(hash_type, sha1, size, raw)` 接收单条神医 JSON 数组的字节，
  保留内嵌视频、音频、字幕的原始轨道号、HDR 信息和章节，去除路径、请求头、外置字幕、附件和封面。
  输入和输出分别限制在 8 MiB 内。表中单独记录来源、版本、验证时间及 SHA‑256。
* 完整 OneMedia 优先，其次使用通过校验的独立记录，最后保留已有未完成结果。
  首次插入后仅接受相同数据重试。补充数据可供 STRM 导出和播放补探测复用，
  不创建 TMDB 身份、不写入原清单的媒体信息引用、不产生原片片段或 P2 精简头。
* `OMRemote.contribute_shenyi` 为单条调用入口。可选的 P2 监听与原有归档回传队列独立。

支持扩展的客户端在原 `GET /api/om-cache/lookup` 带上 `X-OM-Media: 1`。
原有的 `resource` 语义不变。若响应另含 `media_digest` 字符串，可按同一指纹
`GET /api/om-cache/media` 并校验 SHA‑256。仅当该字段明确为 `null` 时，写客户端才可
`PUT /api/om-cache/media` 提交转换后的 JSON。两者均携带原查询的三个参数及相同 Bearer 凭据。
授权有效期 10 分钟，无有效授权返回 412，已有不同内容返回 409。未返回字段时不调用扩展接口。
部署时如使用反代路径白名单，需放行上述业务路径并转发扩展头。只读旧库无此表时仍可查询原有资源。
已有 `compat/ff` 接口在提供明确指纹类型且缺少完整 OneMedia 时可返回 `source=shenyi` 摘要。

## MediaTidy 神医缓存监听与补录（P2）

默认关闭。只在可写远程 OM 连接下工作。服务端需已支持独立媒体信息接口，反代须允许上文的扩展头及路径。
可以在下方 P3 管理页开启，也可以沿用环境变量作为初始设置。
以下为 YaMM 容器的可选配置示例。将三个本机路径替换为实际路径，容器内目录固定。

```yaml
environment:
  YAMM_SHENYI_SYNC: "1"
  YAMM_SHENYI_BACKFILL: "0"
volumes:
  - /path/to/mediatidy/strm:/import/shenyi/strm:ro
  - /path/to/mediatidy/data:/import/shenyi/tidy:ro
  - /path/to/clouddrive2/config:/import/shenyi/cd2:ro
```

只映射本地 STRM 输出和数据库目录。不要把网盘挂载或视频目录映射到这些位置。运行用户须能读取
`mediatidy.db`、`dir_cache.sqlite` 及对应 WAL、SHM 文件。数据库以 SQLite `mode=ro` 打开。
限制映射范围，避免暴露无关配置。无需网盘令牌、神医服务密钥或抓取网络请求。

1. 每 10 秒检查一次 `strm_assistant_organize_pool_items` 的新增 ID，每批最多 128 条。
   以 `/app/strm/` 下的任务作为线索，未完成的任务会延后核对。另分批巡检本地输出，完成一轮后等待 30 分钟。
   巡检遇到不可读目录时继续处理可读文件和实时队列，显示告警并在 5 分钟后重试巡检。
   检测依据是可验证的神医格式落盘结果，不能据此区分远端节点命中与本地生成。只在内存命中且未写文件的结果无法采集。
2. 读取同名 `.strm` 与 `-mediainfo.json`。允许配置的根目录为符号链接，拒绝其下的链接、旧于指针的侧车及不完整记录。
   仅接受 `IsRemote=true` 的单文件结果。`Bitrate` 和轨道的 `IsExternal` 为 null 时按缺省值处理。
   仅支持直接的 `/115open/...`、`/115open(数字)/...` 和带 `/CloudNAS/CloudDrive` 前缀的路径。
   在 CD2 的 `cached_item` 和 `files` 中按父路径和文件名精确查找，必须唯一、为 115 文件、字节数相同并有有效 `Sha1`。
   缺失或歧义时不猜测，不请求 CD2 刷新、取链或读取原片。关联依赖本地目录索引的准确性。
3. 新任务优先，串行处理，每轮最多一条并间隔一秒。先查完整 OneMedia 和云端记录，明确允许上传时才发送白名单 JSON。
   已有完整记录或内容冲突时保留原记录。429 遵守远端冷却，失败按 30 秒起步退避，最长一小时（服务端要求更久时按其要求）。
   同步任务仅在云端摘要相同或上传成功后写入本地独立缓存。
4. 在管理页开启历史补录，或首次启动前设置 `YAMM_SHENYI_BACKFILL=1`，允许补录首次监听之前的本地侧车。
   游标与任务保存在本机 OM 数据库，按远端地址、密钥及本地根目录隔离。重启会重新枚举目录，跳过版本未变的已处理文件。
   切换账号时不会转移旧队列。若保留补录开关，新账号也会独立扫描历史文件。
5. 查看 `GET /api/om-cache/status` 的 `shenyi` 字段。`counts` 按文件当前状态统计，约每 10 秒刷新。
   `uploaded` 表示上传成功，`existing` 为远端已有，`protected` 为受保护或冲突，`duplicate` 为本轮重复指纹，
   `pending` 为排队或退避，`unmatched` 为多次核对未匹配，`invalid` 为无效数据。修复侧车并重新生成后可再检测。

## 神医缓存同步管理页（P3）

进入 **OM 缓存中心 → 神医缓存同步**。页面每 5 秒刷新一次。首次使用时先检查「远程设置」中是否已配置读写连接，
再检查上面的只读挂载。缺少任务库时仍可通过文件巡检发现导出结果。容器需要额外挂载时才需要重建容器。

* **新增监听** 会立即启动或停止本机后台任务。关闭时保留队列并暂停历史补录。重新开启后，程序会补查停用期间的新增文件。
* **开始补录** 让巡检覆盖首次监听前的文件，后续巡检继续包含历史范围。**暂停补录** 保留未处理记录，新增监听继续工作。
  继续补录会重新遍历目录并跳过已处理且版本未变的文件。停止操作不能撤回已被远端接收的数据。
* **同步进度** 按当前连接下的文件最新状态计数。已处理包含上传、命中、跳过和已结束的失败记录。
  自动退避中的文件仍计入待处理。巡检期间分母可能增加。只统计实际进入队列的文件。
* **缓存命中率** 用本机完整 OneMedia 命中数与云端已有记录数之和，除以二者与成功新上传数之和。
  这是 OM 复用率。它无法判断 MediaTidy 使用了哪个神医节点。升级前未区分来源的保护记录不计入命中。
* **失败与待重试** 显示文件名、原因、尝试次数及下次重试时间。可单条或跨页批量重新排队。
  正在处理、已经成功、受保护及已暂停的历史文件不会被重新排队。手动重试仍受远端限流约束。
  手动重试解除旧任务 ID 绑定，重新核对当前 STRM、侧车和 CD2 文件指纹。自动重试仍会检查未完成事件的状态。

管理页保存的设置优先于环境变量，并与当前连接绑定。更换服务器或密钥后需确认新连接的开关。
管理 API 为 YaMM 本机的 `GET /api/om-cache/shenyi?page=1` 和 `POST /api/om-cache/shenyi`，
遵循现有 WebUI 同源检查。操作须携带最新 `revision`，单条重试还需对应的 `ticket`。接口不接受文件路径或远端地址。

## 接口约定

`GET /healthz` 仅返回可用性和协议版本。服务端登录页面、静态资源和健康检查无需令牌。业务请求统一使用 `Authorization: Bearer <API Key>`，缺失、重复或无效凭据返回 401，只读用户写入返回 403。管理接口单独使用管理令牌。以下示例假定 `YAMM_OM_URL` 为服务根地址，`SHA1` 和 `SIZE` 为实际指纹和字节数。

```sh
curl -fsSG "$YAMM_OM_URL/api/om-cache/lookup" \
  -H "Authorization: Bearer $YAMM_OM_TOKEN" \
  --data-urlencode hash_type=3 --data-urlencode "sha1=$SHA1" --data-urlencode "size=$SIZE"
```

哈希类型支持 `2` 和 `3`，SHA‑1 必须为非全零的 40 位十六进制值，字节数为正整数。可回填的未命中返回 `{"resource":null}`，只读未命中还会返回 `"writable":false`。下面是一条尚未补齐素材的示例记录。

```json
{
  "resource": {
    "fingerprint": {"hash_type": 3, "sha1": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "size": 9000},
    "identity": {"media_type": "tv", "tmdb_id": 123, "season": 1, "episodes": [2]},
    "archive_metadata": {"id": 123, "name": "示例剧集", "first_air_date": "2026-01-01"},
    "assets": {}
  }
}
```

电影使用 `movie`、`season: null` 和空集列表。剧集允许特别季 `0`，集号必须为正整数。`archive_metadata` 可包含片名、原名、年份对应的日期、地区、题材、语言、制作公司、播出平台、系列、评分、关键词和演职员。缺失字段表示未获取，已获取但无值的字段可为 `null`。

| 方法与路径 | 内容与结果 |
| --- | --- |
| `GET /api/om-cache/assets/{sha256}` | 只允许下载同一密钥查询命中的清单所列素材。下载端应重新计算 SHA‑256 |
| `PUT /api/om-cache/resources/{sha1}` | 同一密钥先查询未命中后，提交上例内层 `resource` 对象，最大 2 MiB。成功返回 204，身份或内容冲突返回 409 |
| `PUT /api/om-cache/assets/{sha256}` | 仅提交服务端要求补齐的单个素材，非空且最大 8 MiB。服务端验证摘要、格式和所属资源后原子落盘并返回 204 |

`assets` 从 `nfo`、`mediainfo`、`tvshow`、`poster`、`fanart`、`logo`、`still` 映射到小写 64 位 SHA‑256。归档资料须含匹配的 `id` 和电影 `title` 或剧集 `name`。素材清单非空时必须含 `nfo`。服务端校验 NFO 标识及季集、媒体信息 JSON 与文件大小、图片格式与尺寸，拒绝未知字段、重复 JSON 键及无效内容。

先提交清单。收到 428 和 `{"missing":[...]}` 时，只补传缺失且属于本条记录的素材，再次提交清单。素材未齐时不会发布该清单。查询未命中后的回填许可最长 24 小时，单份素材传输许可最长 10 分钟。许可缓存在内存中，过期、被淘汰或服务端重启后返回 412。客户端遇到清单许可失效时会重新查指纹，已命中则停止回填。

独立服务负责素材读写。YaMM WebUI 自身的同名指纹查询接口继续使用原有鉴权，不对外开放素材上传。
