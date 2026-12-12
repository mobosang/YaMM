# 独立 OM 缓存服务

`yamm-om` 是一个可独立运行的 Go 程序。其他整理客户端只需要光鸭提供的哈希类型、SHA‑1 和文件字节数，就能查询已确认的 TMDB 身份、归档分类资料和可用素材。服务只访问自己的 OM 目录，无需 YaMM 主数据库、CD2、TMDB 或云盘令牌。

## 选择使用方式

| 用途 | 配置 |
| --- | --- |
| 只使用 YaMM 本地库 | 首次运行不设 `YAMM_OM_URL`，或在「远程设置」选择「仅本地」 |
| 让其他程序查询已有 OM 库 | 给独立服务设置 `YAMM_OM_TOKEN`，不设写入令牌，`-dir` 指向现有的 OM 缓存目录 |
| 新建可回填的共享库 | 使用下面的 Compose 覆盖文件，给共享库分配独立目录 |
| 在另一台 VPS 运行独立服务和管理页面 | 使用 [compose.om-server.yaml](../compose.om-server.yaml)，为每个使用者签发独立 API Key |
| 其他 YaMM 实例接入已有服务 | 直接使用下面的 WebUI 配置，或在普通 `compose.yaml` 中设置 `YAMM_OM_URL` 和 `YAMM_OM_TOKEN`。可选设置 `YAMM_OM_WRITE_TOKEN` 启用回填 |

只将本机或可信私网服务设为上游。上游返回的身份参与分类，素材会写入媒体库。校验和只验证内容与清单一致。跨主机时建议通过 HTTPS 反向代理接入。禁止把令牌附到 URL、日志或版本库。

## 在独立主机部署服务端 WebUI

独立服务默认使用 `jjjjmo/sbtg2cloud:om-latest`，固定到本版可设置 `YAMM_OM_SERVER_IMAGE=jjjjmo/sbtg2cloud:om-v1.4.0`。YaMM 主程序仍使用 `jjjjmo/sbtg2cloud:latest`。两种镜像都适用于 Linux amd64。

1. 在项目外创建仅部署账号可读的配置文件，例如 `/etc/yamm-om/service.env`，设置权限为 `0600`。分别运行三次 `openssl rand -hex 32`，把三个不同的值填入 `YAMM_OM_TOKEN`、`YAMM_OM_WRITE_TOKEN`、`YAMM_OM_ADMIN_TOKEN`。每个令牌至少 24 个可见 ASCII 字符。前两个是服务端预设凭据，第三个仅用于管理。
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
4. 在已获准的设备上打开 `http://<服务器的 Tailscale IP>:8091/`，用管理令牌登录。管理页面仅在当前页面内存中保留令牌。进入「用户管理 → 新建用户」，按需启用写入权限。新密钥只展示一次，请分别保存读写密钥。重置密钥会使原密钥失效，保留当日用量。可设置过期时间、停用或撤销用户。
5. 公网只需业务 API 时，可使用 [Nginx 配置示例](yamm-om-api.nginx.conf)。替换域名、证书路径和回环端口，放到 Nginx 的 `http` 配置中，执行 `nginx -t` 后再重载。仅放行对外 HTTPS 端口。示例按方法和路径允许权限检查、查询、上传清单和素材传输，其他请求包括首页、管理 API 和健康检查均返回 404。客户端填写服务根地址，如 `https://om.example.com`。

如果已有多个服务通过 TLS SNI 共用 443，示例中的监听地址改为 `listen 127.0.0.1:8443 ssl;`，在现有入口将 OM 域名的 TLS 流量转发到 `127.0.0.1:8443`。客户端地址不变。不要将公网入口直接转发到完整的管理服务端口。

### 限额与日志

| 项目 | 默认值 | 计数方式 |
| --- | --- | --- |
| 查询 QPS | 5 | 每位用户在最近一秒内发起的指纹查询 |
| 写入 QPS | 2 | 每位用户在最近一秒内提交的清单，含补齐素材后的再次提交 |
| 素材下载、上传并发 | 4、2 | 单独限制正在传输的请求数，每项可设为 1 到 8 |
| 每日查询额度 | 0，表示不限 | 每个获准的指纹查询计一次，含未命中。权限检查、被限流的请求、清单和素材传输不计入。用量保存在 SQLite，按北京时间零点重置 |
| 全局 QPS | 0，表示不限 | 覆盖所有用户的业务请求，含预设读写密钥。预设密钥不受个人额度限制，请给客户端分配独立密钥 |
| 请求日志 | 最近 200 条 | 可设置 0 到 2000 条。0 关闭记录。请求日志与运行统计仅在内存中保留 |

用户的查询和写入 QPS 分别可设为 1 到 10000。通过 `/api/om-cache/clients` 读取或创建用户，使用 `PATCH /api/om-cache/clients/{id}` 调整权限和额度、`POST /api/om-cache/clients/{id}/reset` 更换密钥、`DELETE /api/om-cache/clients/{id}` 撤销。管理页面还使用 `/api/om-cache/admin/` 下的状态、缓存条目、日志和设置接口。所有管理请求都需要管理令牌。

## 在 YaMM 管理共享库

1. 打开「自动化流水线 → OM 缓存中心」（`#om-cache`）。本地库可组合搜索媒体资源名称、TMDB 号和 SHA‑1，每页 25 个版本。原有缓存记录和 STRM 生成日志均保留。
2. 点击「远程设置」，选择「远程只读」或「远程读写」。填入服务根地址（如 `https://om.example.com`）和相应令牌。点击「测试连接」会验证令牌权限并显示总耗时，不上传数据。需要新版服务端的 `GET /api/om-cache/access`。
3. 保存后立即生效，当前实例的配置保存在本地状态库中。请保护状态库及其备份。地址相同时留空可保留对应令牌，地址改变需重新输入。切换到只读会清除页面保存的写入令牌。页面设置优先于环境变量，选择「环境变量」可恢复沿用容器配置。
4. 远程读写模式可点击「同步历史缓存」。核对目标和数量并确认，当前本地记录才会加入队列。新生成的记录优先。进度显示已确认、冲突和跳过数量，等待重试的记录仍算待处理。缺少源记录、资料无效或素材缺失时会跳过。切换到「仅本地」会暂停回填，恢复原地址的读写模式后可继续。

顶部命中率按本次启动后的自动整理指纹查询计算。已有本地身份计为本地命中，即使远程补齐了部分资料。仅由远程返回身份计为远程命中。未获得身份计为未命中，包含无法连接远程库的情况。手动检索和测试连接不参与统计。列表的 STRM 命中次数按文件累计，服务重启后仍保留。

### 给其他客户端签发令牌

在可写的 Go 服务端另设 `YAMM_OM_ADMIN_TOKEN`，至少 24 个可见 ASCII 字符，必须与读写令牌不同。此项默认关闭。启用后，在「客户端管理」面板输入管理令牌，验证后即可签发或撤销客户端。新客户端默认只读，按需开启「允许写入」。新令牌仅显示一次，服务端仅保存其 SHA‑256 摘要。撤销后后续请求不能再使用该客户端的读写令牌。管理令牌不保存在本地 YaMM 设置中。

### 通过 Compose 新建共享库

1. 选用包含 `/usr/local/bin/yamm-om` 的镜像。若从当前源码构建，执行 `docker build -t yamm:om-local .` 并在 `.env` 中设置 `YAMM_OM_IMAGE=yamm:om-local`。覆盖文件会让 YaMM 和 OM 服务使用同一镜像，未指定时使用 `jjjjmo/sbtg2cloud:latest`。
2. 分别运行两次 `openssl rand -hex 32`，把不同的随机值填入 `.env` 中的 `YAMM_OM_TOKEN` 和 `YAMM_OM_WRITE_TOKEN`。每个令牌至少包含 24 个可见 ASCII 字符。
3. 设置 `YAMM_OM_DATA` 为共享库的独立目录，默认 `./om-shared`。提前创建并授权给 `PUID:PGID`，默认 `99:100`。不要把它指向 YaMM 正在写入的本地库。
4. 在项目目录执行以下命令。

```sh
docker compose -f compose.yaml -f compose.om.yaml config --quiet
docker compose -f compose.yaml -f compose.om.yaml up -d
docker compose -f compose.yaml -f compose.om.yaml ps
```

默认只在 Compose 网络内提供 `http://om-cache:8091`，没有映射到宿主机端口。YaMM 可以在共享库短暂不可用时独立启动。切换到「仅本地」会保留本地素材和待回填记录。

### 单独运行与只读兼容

在 `dataplane` 目录使用 Go 1.23 构建，不需要 Python 或 OneMedia 运行时。下例假定已在环境中单独设置读取令牌。

```sh
go mod tidy
CGO_ENABLED=0 go build -o ./yamm-om ./cmd/yamm-om
unset YAMM_OM_WRITE_TOKEN
unset YAMM_OM_ADMIN_TOKEN
./yamm-om -dir /data/om-cache -addr 127.0.0.1:8091
```

`-dir` 下包含 `index.sqlite3` 与 `assets/`。省略写入令牌时以 SQLite 只读模式打开现有库，要求当前版本的 SHA‑1 主键及分类资料表。对正在使用的 WAL 库需能读取相应的 `-wal` 与 `-shm` 文件。迁移时使用一致的 SQLite 备份和对应素材，勿单独复制运行中的主文件。新建可写库使用单独目录并配置不同的写入令牌。

## YaMM 的命中与回填顺序

- 自动整理先查本地指纹。资料不足才向共享库查询。同一指纹并发查询会合并。完整命中可跳过 TMDB 识别，仍检查文件名中的显式编号、季集、人工记忆和归档规则。手动要求重新识别时绕过缓存身份。
- STRM 先确定本次归档的身份。类型、TMDB ID、季、集列表均一致才导入素材。按 SHA‑256 去重并验证内容，使用本次归档路径生成 STRM。启用探测且命中媒体流 JSON 时无需 OneMedia 读取视频。
- 远端未命中、超时或校验失败时沿用本地流程。元数据查询超时 3 秒，网络错误后暂停新查询 15 秒。单条资源的素材导入限时 20 秒。本地已有资料优先，「OM 缓存中心」展示本地条目。
- 遇到 HTTP 429，YaMM 读取 `Retry-After`（秒数或 HTTP 日期）与 `X-OM-Limit-Scope`。等待不超过一秒时，当前步骤最多原地重试一次。较长的等待时间按服务地址和凭据保存在本地库，重启后继续生效。仅受限操作暂停，查询额度用尽时本地命中和后台回填仍可继续。全局限流会暂停所有远程业务操作。可在「OM 缓存中心」查看剩余等待时间。
- 配置写入令牌后，确认归档和保存 STRM 素材时将新增或更新的记录加入本地 SQLite 队列。只同步相关身份、归档字段与下列素材，不发送原始视频或本地 STRM 指针。素材以原始字节发送，启用前请确认允许共享其内容。
- 回填按服务地址隔离，失败后从 15 秒逐步退避至 30 分钟。重启后继续，较早的回执不会清除同一文件后续的更新。身份冲突保留两侧原记录并记录告警。启用服务不会批量上传历史库。

## 接口约定

`GET /healthz` 只返回可用性和协议版本。服务端登录页面、静态资源和健康检查无需令牌，业务与管理 API 使用 `Authorization: Bearer <token>`。素材与资源查询用读取令牌，上传用写入令牌。权限检测接受读或写令牌。以下示例假定 `YAMM_OM_URL` 为服务根地址，`SHA1` 和 `SIZE` 为实际指纹和字节数。

```sh
curl -fsSG "$YAMM_OM_URL/api/om-cache/lookup" \
  -H "Authorization: Bearer $YAMM_OM_TOKEN" \
  --data-urlencode hash_type=3 --data-urlencode "sha1=$SHA1" --data-urlencode "size=$SIZE"
```

哈希类型支持 `2` 和 `3`，SHA‑1 必须为非全零的 40 位十六进制值，字节数为正整数。查询未命中返回 `{"resource":null}`。下面是一条尚未补齐素材的示例记录。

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
| `GET /api/om-cache/assets/{sha256}` | 按清单中的摘要取原始素材，下载端应重新计算 SHA‑256 |
| `PUT /api/om-cache/resources/{sha1}` | 提交上例内层 `resource` 对象，最大 2 MiB。成功返回 204，身份或文件指纹冲突返回 409 |
| `PUT /api/om-cache/assets/{sha256}` | 发送单个素材的原始字节，非空且最大 8 MiB，服务端校验通过后原子落盘并返回 204 |

`assets` 从 `nfo`、`mediainfo`、`tvshow`、`poster`、`fanart`、`logo`、`still` 映射到小写 64 位 SHA‑256。写入时先提交清单。如果服务返回 428 和 `{"missing":[...]}`，只补传缺失且确实属于本条记录的摘要，再次提交清单。素材未齐时不会发布该清单。迟到的纯身份更新会保留已有素材。

独立服务负责素材读写。YaMM WebUI 自身的同名指纹查询接口继续使用原有鉴权，不对外开放素材上传。
