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

.venv/bin/python -m pytest                      # 15 项自动化核对
.venv/bin/python scripts/verify_e2e.py          # 真实 gunicorn + HTTP 全流程
#   （默认含 300 MiB 正文与内存采样；只想快速跑：--size-mib 20 或 --skip-large）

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

也可以把 `samples/files/demo-vol1-revisits.warc`、
`demo-vol2-originals.warc` 用文件选择框自行上传（支持多选 / 多次追加）。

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
先写临时文件、`fsync` 后原子改名为 `handover.warc`，并在页面给出大小与
SHA-256。勾选列表保存在服务端会话状态中，补齐卷后可一键按原选择重试。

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
`{"set":"good|missing|originals|broken"}`。

## 7. 内存策略（256 MiB 上限 / 300 MiB 正文）

- 索引只存元数据与记录偏移，不存正文；
- 上传由 Werkzeug 分块落临时文件，本服务再以 64 KiB 分块拷入卷目录；
- 正文抽取、摘要、WARC 回写、成品 SHA-256 全部固定小块流式；
- 实测 gunicorn（1 worker/4 线程）处理 300 MiB 单正文时，全进程
  `VmRSS` 峰值合计约 **61 MiB**、单进程 `VmHWM` 约 **36 MiB**
  （见 `scripts/verify_e2e.py` 输出）。

## 8. 目录结构

```
app/
  server.py        # Flask 页面路由 + JSON API
  core.py          # 会话存储 / WARC 索引 / 引用链 / 摘要 / 流式打包
  digestutil.py    # 记录号归一化、base32/hex/base64 摘要解析
  sample_data.py   # 确定性演示 WARC 生成（网页按钮也用它）
  templates/ static/
samples/
  make_samples.py  # 生成 samples/files/*.warc
  files/           # 随仓的 3 个小型未压缩 WARC 1.1 样例卷
tests/test_pipeline.py
scripts/verify_e2e.py   # 真实 gunicorn HTTP 全流程 + 300MiB/内存核对
Dockerfile docker-compose.yml
```
