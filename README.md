# WARC 复访交接台（离线阅览室）

档案馆把去重保存的网页移交离线阅览室：很多 `revisit` 复访记录只保存了
HTTP 响应头，真正的正文要沿 `WARC-Refers-To` 从原卷找回。本服务提供一个
Flask + warcio 的交接页面：上传多卷**未压缩 WARC 1.1**，勾选要移交的复访，
跨卷 / 跨复访引用链找回正文并校验摘要，整包成功后才能下载一个**只含所选
记录**、每条都还原为可独立读取的 `response` 的 WARC 1.1。

---

## 1. 用 Docker Compose 启动（推荐）

```bash
docker compose up --build
```

打开 <http://localhost:8000>（同样映射到了 <http://localhost:5000>）。

- `docker-compose.yml` 已设置 `mem_limit: 256m`。
- 上传卷、会话状态与生成结果保存在命名卷 `warc-data`（容器内 `/data`）。
- 停止：`docker compose down`；连同数据清空：`docker compose down -v`。

> 镜像基于 `python:3.11-slim`，单 gunicorn worker + 4 线程；大正文全程
> 64 KiB 分块流式落盘 / 回写，300 MiB 正文也不会进入堆内存。

## 2. 本地直接运行

```bash
python3 -m venv .venv          # Debian/Ubuntu 若缺 ensurepip：apt install python3.11-venv
                               # 或 python3 -m pip install --user virtualenv && python3 -m virtualenv .venv
.venv/bin/pip install -r requirements.txt

# 生成随仓演示样例 samples/files/*.warc（也可直接用网页按钮生成）
.venv/bin/python samples/make_samples.py

.venv/bin/python -m pytest                      # 28 项自动化核对
.venv/bin/python scripts/verify_e2e.py          # 真实 gunicorn + HTTP 全流程
#   （默认含 300 MiB 正文与内存采样，以及坏区登记/生成交错场景；
#     只想快速跑：--size-mib 20、--skip-large 或 --skip-damage）

make run        # 等价于 gunicorn 监听 127.0.0.1:8000
# 或 python wsgi.py（Flask 内置服务器，仅开发用）
```

## 3. 网页操作与演示脚本

页面右侧“网页演示样例”可一键把确定性样例装入当前会话（固定 `urn:uuid`
记录号，由 `app/sample_data.py` 生成）：

1. **完整两卷**：4 条 IPD 复访，覆盖
   - 直接跨卷引用（`rev-news → orig-news`）；
   - `复访 → 另一条复访 → 正文` 的成链引用
     （`rev-home-later → rev-home → orig-home`）；
   - 同卷引用（`rev-about → orig-about`）。
   一键载入并生成成功，可直接下载。
2. **缺卷演练（先只传复访卷）**：立即报错并指出缺失引用所在记录号。
   再点 **“补齐缺卷：载入原卷并按原选择重试”**，服务沿用原勾选重新生成，
   整包成功后出现下载按钮。真实手工流程等价于：追加上传原卷 → 点错误面板
   的“按原选择重试”。
3. **异常样例**：同卷内置
   - `missing-reference`：`…4444…0002` 指向不存在的记录（模拟缺卷）；
   - `reference-cycle`：`…0003 ↔ …0004` 成环；
   - `digest-mismatch`：`…0001` 的 `WARC-Payload-Digest` 与正文不符；
   - `unsupported-http-coding`：chunked 与 gzip 响应（明确不处理）。
4. **坏区演练**：载入完整两卷、勾选 4 条复访，并在复访卷内登记一段
   确定性坏区后打包；页面立即给出**受影响的所选复访**、命中的**记录号 /
   卷 / 坏区范围**和整条引用链的实际取用位置。

也可以把 `samples/files/demo-vol1-revisits.warc`、
`demo-vol2-originals.warc` 用文件选择框自行上传（支持多选 / 多次追加）。

## 3.1 卷内坏区登记（隔离受损记录）

档案员拿到卷内坏区报告后，在页面“卷内坏区登记”面板选择**已上传的卷**，
填写 `start` / `end` 两个**字节偏移**：从 0 起算，区间**含起不含止**
（`[start, end)`）。

- 登记只写会话里的 `damage.json`（原子改写），**不重传、不重扫整卷**，
  页面刷新 / 服务重启后仍在；可随时“移除”。
- 偏移校验：必须为非负整数，`end > start`，且不能超过卷大小；可用
  `0x` 前缀写十六进制。
- **整包保护**：构建时，对每条所选复访的整条 `WARC-Refers-To` 链，按
  **实际取用的卷和记录偏移**，把该记录的 **WARC 头区间**与**数据块区间**
  分别与坏区求交（半开区间）。任意一处相交，就**不发布整包**：页面列出
  - 受影响的所选复访记录号；
  - 命中的记录号、命中部位（WARC 头 / 数据块）、记录所在卷与偏移；
  - 命中的坏区编号与 `[start, end)`（含备注）；
  - 该链逐节点的取用卷、偏移、头区间与数据块区间。
  记录同时存在于多个卷时，只看**实际取用**的那一份；健康副本不受另一卷
  坏区拖累。
- **生成期间也能登记**：登记走独立的坏区锁，不等待长时间持锁的构建。
  构建在开始前取一次坏区快照，在**提交点**（临时文件写完、`os.replace`
  发布前）再读一次；因此
  - 生成期间新登记、且命中本包的坏区 → 丢弃临时文件、整包不发布；
  - 与本包无关的新坏区 → **不中断、不重做**生成，已写内容照常发布；
  - 已发布的包**不因后续登记而撤下**；每次成功构建使用独立文件名，
    新包不会覆盖旧包；页面在失败时仍给出旧包下载入口。
- 旧会话（索引中没有记录长度）无需重扫：命中检查只按需读取那条记录的
  WARC 头补充长度，内存仍为固定小块。

JSON 接口：

```bash
GET    /api/sessions/<sid>/damage              # 列出坏区
POST   /api/sessions/<sid>/damage              # {"volume_id","start","end","note"}
DELETE /api/sessions/<sid>/damage/<region_id>  # 移除
```

## 4. 处理规则

只处理满足以下条件的记录，其余在“其他记录”区列出且不可勾选，API 强提时
返回明确错误：

- `WARC-Type: revisit` 且 `WARC-Profile` 含
  `revisit/identical-payload-digest`（兼容 1.0 / 1.1 Profile URI）；
- 引用链上的每条记录，其 HTTP 响应都不是 `Transfer-Encoding: chunked`，
  也没有非 `identity` 的 `Content-Encoding`（gzip/deflate/br/zstd 等）。

解析时以 `WARC-Refers-To`（记录 ID，自动忽略 `< >` 包裹）在**整个会话的
全部已上传卷**建立的索引中查找下一条，因此天然支持跨卷与
`复访 → 复访 → … → response`。

正文从终止的 `response` 记录按 WARC 偏移随机定位、分块拷到会话暂存文件，
同时计算 SHA-1。链上**每一条复访**的 `WARC-Payload-Digest` 都必须与实际
正文摘要一致；摘要声明兼容 WARC 标准的 `sha1:<base32>`、十六进制以及
base64。

错误一律带“出错的记录号”：

| 错误码 | 含义 | 记录号字段 |
| --- | --- | --- |
| `missing-reference` | `WARC-Refers-To` 目标在所有卷中都不存在（常为缺卷） | 持有该引用的复访 `record_id`，并给 `missing_id` |
| `reference-cycle` | 引用成环 | `record_ids` 列出环上全部记录 |
| `digest-mismatch` | 实际 SHA-1 与某条复访声明不符 | 声明不符的那条复访，并给 expected/actual |
| `unsupported-http-coding` | 分块或压缩响应 | 对应记录 |
| `damaged-region` | 记录（WARC 头或数据块）与已登记坏区相交 | 命中的记录，并给 `volume_id` / `volume_name` / `region_id` / `region_start` / `region_end` / `part`；报告的 `affected_revisits` / `damage_hits` / `damage_chains` 给出完整核对链 |
| `unsupported-revisit-profile` / `missing-refers-to-header` / … | 其他不可处理情形 | 对应记录 |

## 5. 输出 WARC

- WARC **1.1**、未压缩；
- **仅**包含所选且全部校验通过的记录（无 `warcinfo` 等额外记录），顺序与
  提交的勾选顺序一致；
- 每条为 `WARC-Type: response`、
  `Content-Type: application/http; msgtype=response`，WARC 块 =
  “该复访保存的 HTTP 状态行 + 响应头（`Content-Length` 按还原正文校正）+
  CRLF CRLF + 正文”，可被 warcio / 浏览器独立解析；
- 保留该复访自己的 `WARC-Record-ID`、`WARC-Target-URI`、`WARC-Date`、
  HTTP 状态与响应头（含演示用的 `X-Revisit-Label`，可据此证明用的是复访头
  而非原卷头），并保留其 `WARC-Payload-Digest` 声明；warcio 另算
  `WARC-Block-Digest`。

**全有或全无**：只要有一条错误，就不落地正式包，下载地址返回 404；成功时
先写临时文件、`fsync`、计算 SHA-256，然后在坏区锁内做提交点复核并原子改名
为独立文件名（`handover-<时间>-<随机>.warc`）。每次成功构建保留自己的文件，
后续登记坏区或再构建都不会覆盖 / 撤下已发布的包。页面给出大小与 SHA-256。
勾选列表保存在服务端会话状态中，补齐卷 / 移除坏区后可一键按原选择重试。

## 6. JSON API（便于脚本 / 自动核对）

```bash
BASE=http://localhost:8000
SID=$(curl -s -X POST $BASE/api/sessions | python3 -c 'import sys,json;print(json.load(sys.stdin)["sid"])')

curl -s -F "files=@vol1.warc" -F "files=@vol2.warc" \
  $BASE/api/sessions/$SID/volumes

curl -s -X POST $BASE/api/sessions/$SID/build \
  -H 'Content-Type: application/json' \
  -d '{"record_ids":["<urn:uuid:...>"]}'
# 成功 200，失败 422 且 report.errors 给出记录号

curl -L -o handover.warc $BASE/api/sessions/$SID/download
curl -s $BASE/api/sessions/$SID            # 会话索引 / 勾选 / 上次报告
```

演示数据：`POST /api/sessions/<sid>/demo`，JSON
`{"set":"good|missing|originals|broken"}`；坏区演练用
`{"set":"damage"}`（载入两卷、登记确定性坏区并构建，返回命中的记录 / 卷 / 坏区）。

## 7. 内存策略（256 MiB 上限 / 300 MiB 正文）

- 索引只存元数据与记录偏移（含每条记录的头长度与块长度），不存正文；
- 上传由 Werkzeug 分块落临时文件，本服务再以 64 KiB 分块拷入卷目录；
- 正文抽取、摘要、WARC 回写、成品 SHA-256 全部固定小块流式；
- 坏区登记只写一小段 JSON，不读卷；命中检查只做区间整数比较。旧会话缺
  记录长度时也只按需读一次该记录的 WARC 头，不重扫整卷；
- 实测 gunicorn（1 worker/4 线程）处理 300 MiB 单正文时，全进程
  `VmRSS` 峰值合计约 **63 MiB**、单进程 `VmHWM` 约 **38 MiB**
  （见 `scripts/verify_e2e.py` 输出）。

## 8. 目录结构

```
app/
  server.py        # Flask 页面路由 + JSON API（含 /damage 登记接口）
  core.py          # 会话存储 / WARC 索引 / 引用链 / 摘要 / 流式打包 / 坏区登记
  digestutil.py    # 记录号归一化、base32/hex/base64 摘要解析
  sample_data.py   # 确定性演示 WARC 生成（网页按钮也用它）
  templates/ static/
samples/
  make_samples.py  # 生成 samples/files/*.warc
  files/           # 随仓的 3 个小型未压缩 WARC 1.1 样例卷
tests/test_pipeline.py
scripts/verify_e2e.py   # 真实 gunicorn HTTP 全流程 + 300MiB/内存 + 坏区交错核对
Dockerfile docker-compose.yml
```
