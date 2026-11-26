# 单机备份仓（Backup Store）

基于 FastAPI 的单机备份仓库。值班员上传数据库备份，拿到备份编号后可随时**流式取回原件**。
文件按定长切块，以 SHA-256 内容寻址，**相同块只存一份**；仓容量按**不同块的总字节数**计量，
放不下时按入仓顺序（FIFO）淘汰最早的备份。

## 核心语义

| 需求 | 实现 |
| --- | --- |
| 定长切块、相同块只存一份 | 每块按 SHA-256 命名，分片目录 `blocks/xx/yy/<digest>`；同一块无论出现在哪个备份、出现几次，只占一份空间 |
| 容量按不同块总字节数计 | `used_bytes = Σ 活块大小 + Σ 在途恢复钉住的孤儿块大小` |
| 放不下时从最早备份淘汰，腾够即停 | `_plan_eviction()` 按 FIFO 逐个加入淘汰集合，一旦投影容量满足就停止 |
| 入仓不等待在途恢复 | 恢复只对块加"钉住"计数，不参与阻塞；能腾够就立刻入仓 |
| 淘汰后拒绝新恢复，已开始的恢复读完 | 淘汰即从备份表删除（新恢复返回 404）；已打开的恢复持有 pin，块在恢复结束前不删除、仍占容量 |
| 空间不足/保存失败，旧备份全保留 | 容量不足返回 507，不动任何状态；落盘/清单失败回滚内存状态并清理暂存，已提交备份不受影响 |
| 重启后可取回未淘汰备份 | `manifest.json` 原子替换 + `.bak` 备份；启动时按清单对账块文件 |

### 在途恢复与容量

- 恢复开始时给涉及的每个块计数（pin）。
- 淘汰时，被 pin 住的块**不能释放**，FIFO 会继续淘汰更晚的备份，直到能腾够空间；
  若把所有可淘汰备份都算上仍不够，则本次上传返回 `507`，**一个旧备份都不会被删**。
- 备份被淘汰但其块仍被在途恢复钉住时，这些块成为"孤儿块"，留在磁盘上并继续计入容量；
  恢复结束（连接关闭/客户端断开）后才删除并释放容量。

## HTTP 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `POST` | `/backups?filename=<可选原名>` | 流式上传备份，返回 `201` 与备份信息（含 `id`、`sha256`、`new_distinct_bytes`、`evicted_backup_ids`） |
| `GET` | `/backups/{id}/download` | 流式取回原件，带 `Content-Length`、`X-Backup-Id`，有原名时带 `Content-Disposition` |
| `GET` | `/backups` | 列出在仓备份（按入仓顺序） |
| `GET` | `/backups/{id}` | 查看单个备份元数据；不存在返回 `404` |
| `GET` | `/storage` | 容量与占用统计（含当前 `blocks_dir`） |
| `POST` | `/disk/swap`（别名 `/storage/migrate` 等） | **在线换盘**：把块文件迁到新挂载盘，见下文 |
| `GET` | `/disk/status` | 当前块目录与迁移状态 |
| `GET` | `/health` | 健康检查（含统计），供容器健康探针使用 |

状态码：成功 `201`/`200`；备份不存在（含已淘汰）`404`；
即使淘汰全部旧备份仍放不下时 `507 insufficient_storage`；落盘失败 `500 backup_save_failed`。
换盘参数缺失 `400 invalid_migration_target`；复制/校验/落盘失败 `500 disk_migration_failed`
（旧块目录继续生效）。

## 在线换盘（Disk Swap / Block Migration）

Compose 已预先挂载一块新盘到 `/mnt/newdisk`（独立命名卷 `backup-new-disk`）。调用：

```bash
# 使用环境变量 BACKUP_NEW_DISK_DIR 作为目标（Compose 已配置，可不带请求体）
curl -s -X POST http://localhost:8000/disk/swap

# 或显式指定新盘挂载点（块树写到 <target_dir>/blocks；
# 若路径本身以 blocks 结尾，则直接作为块目录）
curl -s -X POST http://localhost:8000/storage/migrate \
  -H 'Content-Type: application/json' \
  -d '{"target_dir":"/mnt/newdisk"}'
```

响应 `200` 含 `blocks_dir`（新块目录）、`migrated_blocks`、`migrated_bytes`、
`block_count` 等字段。为兼容不同调用习惯，同时注册了 `/disk/migrate`、
`/storage/migrate-blocks`、`/admin/migrate-disk`、`/migrate-blocks` 等别名，
请求体/查询参数也接受 `target`、`new_disk_dir`、`blocks_dir`、`path`、`destination`
等键名。

语义保证：

- **清单不动**：`manifest.json` / `.bak` 仍在原 `BACKUP_DATA_DIR`（默认 `/data`），
  其中额外记录当前生效的 `blocks_dir`。
- **复制期间不挡业务**：先做一遍**不带提交锁**的批量复制；上传照常提交、FIFO
  淘汰（轮换）照常进行、下载照常读块。
- **切换只短暂停住提交/回收**：批量复制完成后，在提交锁内做最后一次增量补齐，
  把“届时”所有在仓备份引用的块、以及全部在途恢复 pin 住的块（含已淘汰的孤儿块）
  复制并校验（存在且大小一致，增量块按 SHA-256 校验），清理新树上的游离文件，
  然后先持久化清单中的 `blocks_dir`，再翻转内存中的块目录。
- **成功后旧块目录即可移走**：所有读路径都按当前 `blocks_dir` 重新定位文件，
  而在途恢复所需块已在新盘备齐，因此已开始的下载移走旧目录后仍能读完；
  切换前已开始、块还暂存在原 `tmp/` 的上传，提交时若遇到跨文件系统
  `rename(2) EXDEV`，会自动改为“复制 + fsync + 原子替换”，仍提交到新盘。
- **重启一致**：重启时从清单读取 `blocks_dir`，之后读写都在新盘。
- **失败安全**：目标不可用、复制/校验或清单落盘失败都会返回错误；复制期间已提交
  的清单变更（上传、淘汰）全部保留，内存与清单都继续指向旧块目录，重启前后一致；
  已复制到目标的残片使用临时文件，不影响旧盘，修复后可重试（支持断点跳过同尺寸块）。

切换成功后旧块目录立即可移走（无需重启，在途下载不受影响）；确认无误后删除即可释放旧卷空间：

```bash
docker compose exec backup-store sh -c 'mv /data/blocks /data/blocks.old'
# 观察一段时间后删除 /data/blocks.old
```

## 配置（环境变量）

| 变量 | 默认值 | 含义 |
| --- | --- | --- |
| `BACKUP_DATA_DIR` | `/data` | 数据目录（暂存、清单；换盘后清单仍在这里） |
| `BACKUP_CAPACITY_BYTES` | `10737418240`（10 GiB） | 仓容量上限（字节） |
| `BACKUP_CHUNK_SIZE` | `1048576`（1 MiB） | 定长切块大小（字节） |
| `BACKUP_NEW_DISK_DIR` | 未设置；Compose 中为 `/mnt/newdisk` | 换盘 API 不带请求体时使用的新盘挂载点（亦接受 `BACKUP_MIGRATION_TARGET_DIR`、`BACKUP_NEW_DATA_DIR`、`BACKUP_TARGET_DIR` 等别名） |

## 运行

### Docker Compose（推荐）

```bash
docker compose up -d --build
curl http://localhost:8000/health
```

Compose 挂载两个命名卷：`backup-data`（→ `/data`，清单与暂存）和预先挂好的新盘
`backup-new-disk`（→ `/mnt/newdisk`，换盘目标）。调整容量/块大小改
`docker-compose.yml` 的 environment 后 `docker compose up -d` 即可。
生产环境可把 `backup-new-disk` 替换成实际块设备/宿主机目录绑定挂载。

### 本地

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

### 用法示例

```bash
# 上传，记录返回的 id
curl -s -X POST --data-binary @dump.sql "http://localhost:8000/backups?filename=dump.sql"

# 流式取回
curl -fOJ http://localhost:8000/backups/<id>/download
```

## 持久化与崩溃恢复

- 上传先写入 `tmp/` 暂存块，提交时 `rename` 进分片目录（同文件系统原子移动），
  再更新内存状态并 **fsync 落盘清单**，最后才删除无引用块。
- 清单先写临时文件再 `os.replace` 原子替换，并额外保留一份 `manifest.json.bak`。
- 启动时以清单为准对账：清单引用但文件缺失则启动报错（避免静默丢数据）；
  磁盘上无引用的游离块、残留暂存文件会被清理。

## 目录结构

```
app/
  config.py    # 环境变量配置（含 BACKUP_NEW_DISK_DIR）
  storage.py   # 内容寻址块存储、FIFO 淘汰、在途恢复 pin、清单持久化、在线换盘
  main.py      # FastAPI 路由与流式响应（含 /disk/swap 换盘 API）
tests/         # 去重、淘汰、在途恢复、回滚、重启对账、在线换盘等测试
Dockerfile
docker-compose.yml
```

## 测试

```bash
pip install -r requirements-dev.txt
pytest -q
```
