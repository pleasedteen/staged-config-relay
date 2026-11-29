# config-distributor

一个用 **TypeScript + Node.js（零运行时依赖）** 实现的配置发布中间件。
同一台机器上的多个服务进程（实例）通过可断开的 TCP 长连接接收配置，
值班员可以创建发布、按实例分批放行，并暂停 / 继续 / 撤回任一发布。

所有持久化都基于本地文件（事件日志 + 原子状态快照 + 内容寻址 blob），
中间件和实例都可以被 `kill -9` 后重启并收敛到正确状态。

---

## 1. 设计总览

```
                ┌────────────────────────── 一个 TCP 端口 7801 ──────────────────────────┐
                │                                                                        │
   值班员 CLI ──控制帧──▶│                      配置发布中间件 (server-main)                    │
                │            事件日志 events.log + state.json + blobs/<sha256>            │
                │                                                                        │
   svc-a 进程 ◀─代理帧─┐                                         ┌─代理帧─▶ svc-b 进程      │
   svc-c 进程 ◀─代理帧─┘                                         └────────                 │
        各自持久化 state-<id>.json（整份生效配置 + 版本 + 摘要）                            │
                └────────────────────────────────────────────────────────────────────────┘
```

### 1.1 中间件持久化（`data/server/`）

| 文件 | 作用 |
| --- | --- |
| `events.log` | append-only、每条 `fsync` 的 JSONL 事件流，是事实来源 |
| `state.json` | 原子写（临时文件 + `fsync` + `rename`）的派生状态检查点 |
| `blobs/<sha256>` | 内容寻址的整份配置快照，按 `实例 × 版本` 引用 |

命令处理顺序：先写 blob → 追加并 fsync 事件 → 更新内存投影 → 原子写检查点。
启动时若检查点缺失或与事件数不一致，就重放整个事件日志，因此 `SIGKILL`
只会让最后一条未完成的命令"整体生效或整体不生效"，不会出现撕裂状态。

### 1.2 实例持久化（`data/instances/state-<id>.json`）

每个实例把 `{ version, digest, config }` 作为**一整份生效配置**原子落盘。
断联期间继续对外提供这份本地配置；重连后只上报版本和全量配置的 sha256 摘要。

### 1.3 折叠规则（每个实例独立）

```
生效配置 = 初始配置
          ⊕ 所有"已对该实例放行 且 未撤回"的发布
            按发布创建时间从早到晚叠加，同键以创建时间较晚的发布为准
```

- 暂停：只是不允许**新的批次放行**；暂停前已经放行的批次照常交付。
- 撤回：把该发布从折叠集合里移除并重算目标，其他发布的影响原样保留。
- 每次目标内容真正变化才分配一个新的单调递增版本号（内容不变则复用版本）。

### 1.4 重连/在线对账协议（保证传输极小）

帧格式统一为 `uint32 BE 长度 + UTF-8 JSON`，每个帧的 4 字节头也计入字节。

1. 实例连接后发 `hello { version, digest }`。
2. 服务端比对摘要：
   - 摘要已等于目标 → 只回一个**确认型 reconcile**（不带任何配置数据）；
   - 否则按摘要找到实例当前内容对应的快照，与目标快照做 **直接 diff**，
     只发送净差异（增 / 改 / 删的键）；
   - 摘要无法识别的极端情况，退化为发送**一整份快照**（仍有界）。
3. 实例本地应用 diff，重新计算 sha256，与目标摘要一致后原子落盘并回 `ack`。
4. **实例生效版本严格单调**：任何 `targetVersion < 当前版本` 的迟到交付都被拒绝
   （回一个带 `currentVersion/currentDigest` 的 `rejected ack`，本地状态不变）。
   同版本同摘要的确认型消息是幂等的。
5. **同连接自动收敛**：每个 ack（含拒绝）都附带实例此刻真实持有的
   `currentVersion/currentDigest`。服务端据此在**同一条 TCP 连接**上重新对账，
   因此确认丢失、连续快速放行（新增键尚未确认又放行删除该键）等场景都无需人工
   干预、无需重启即可收敛到最终目标。
6. **确认水位只升不降**：服务端接受任何指向"已分配 (版本, 摘要) 快照"的确认，
   包括落后于当前目标的迟到确认；它会被持久化进事件日志，但确认水位与各批次
   进度只允许前进。迟到的配置交付不能回退实例生效版本，迟到的确认也不能回退
   发布端确认水位。
7. **批次进度只计实际覆盖**：每个目标版本记录其整份快照真正折叠了哪些发布
   （`coverage`）。一次确认只把该版本覆盖的发布标记为已确认；在该快照之后才
   放行的发布保持待确认，撤回的发布不再计入待确认进度。

> 因为是"当前内容 → 目标内容"的净 diff，断联期间哪怕发生了上百次目标变更，
> 只要最终大值都恢复了，重连时就只传输真正剩下的短键差异。验证场景里
> 103 次变更后的重连，双向应用层字节合计只有 **691 字节**（预算 32 KiB）。

---

## 2. 目录结构

```
config-distributor/
├── package.json            # 仅 TypeScript / @types/node 两个开发依赖
├── tsconfig.json
├── verify.sh               # 一条命令跑完整验证（< 80 秒）
├── src/
│   ├── rng.ts              # 固定种子的 mulberry32 随机数（可复现夹具）
│   ├── fixtures.ts         # 初始配置 / 102 次旋转 / 恢复发布 的确定性夹具
│   ├── protocol.ts         # 领域模型与全部线上消息类型
│   ├── frames.ts           # 长度前缀 JSON 帧 + 双向字节计量
│   ├── util.ts             # 摘要、diff、原子写等
│   ├── store.ts            # 事件溯源存储、折叠、版本与快照管理
│   ├── server.ts           # 中间件核心：代理连接 + 控制连接 + 对账
│   ├── server-main.ts      # 中间件进程入口
│   ├── instance.ts         # 模拟服务实例（可独立重启、断联续用）
│   ├── instance-main.ts    # 实例进程入口
│   ├── control-client.ts   # 控制面 TCP 客户端
│   ├── cli.ts              # 值班员命令行
│   ├── fixtures-cli.ts     # 查看 / 导出夹具
│   └── verify.ts           # 端到端验证器（30 项检查）
└── dist/                   # tsc 产物
```

---

## 3. 快速开始

```bash
cd config-distributor
npm install        # 只装 TypeScript 工具链，无运行时第三方依赖
npm run build
```

### 3.1 启动中间件

```bash
node dist/server-main.js --data-dir ./data/server --port 7801 --host 127.0.0.1
# 输出：{"event":"server-started",...}
```

### 3.2 启动模拟实例（每个都是独立 OS 进程，可单独 kill / 重启）

```bash
node dist/instance-main.js --id svc-a --port 7801 --state-dir ./data/instances
node dist/instance-main.js --id svc-b --port 7801 --state-dir ./data/instances
node dist/instance-main.js --id svc-c --port 7801 --state-dir ./data/instances
```

实例持续向 stdout 打印 JSON 事件（`connected` / `acked` / `rejected` /
`disconnected` 等）。向它的 stdin 写命令还可以主动断联或查状态：

```bash
echo '{"cmd":"disconnect"}' | node dist/instance-main.js --id svc-a ...
echo '{"cmd":"status"}'     | node dist/instance-main.js --id svc-a ...
# 断联后内置 120ms 自动重连循环，无需人工干预
```

### 3.3 值班员操作（另开终端）

```bash
# 总览：各实例确认版本 / 目标版本 / 在线状态，各批次进度
node dist/cli.js status

# 创建一个包含"设置 + 删除"的发布（--file 也可直接喂 ConfigOp[] JSON）
node dist/cli.js create --set short/setting-00=hello --delete short/setting-09 --note "first"
# -> 返回 releaseId，例如 R0001

# 按实例分批放行
node dist/cli.js gate R0001 --instances svc-a
node dist/cli.js gate R0001 --instances svc-b,svc-c

# 暂停 / 继续 / 撤回
node dist/cli.js pause R0001
node dist/cli.js resume R0001
node dist/cli.js withdraw R0001

# 直接读取实例正在使用的整份配置（每次读取都是一个完整版本）
node dist/cli.js read svc-a            # 断联也能读：用中间件持久化的已确认快照
node dist/cli.js read svc-a --live     # 在线时直接向运行中的实例要实时配置

node dist/cli.js releases              # 列出全部发布
```

### 3.4 强制结束与恢复演练

```bash
pkill -9 -f server-main.js             # 中间件被 kill -9
node dist/server-main.js --data-dir ./data/server --port 7801   # 重放事件日志恢复

pkill -9 -f "instance-main.js --id svc-a"
node dist/instance-main.js --id svc-a --port 7801 --state-dir ./data/instances
# 实例凭本地 state-svc-a.json 继续服务，重连后自动收敛到最新目标
```

---

## 4. 一键本地验证

```bash
./verify.sh
# 等价于：npm run build && node dist/verify.js
```

固定种子、完全可复现，约 **7 秒**完成（预算 80 秒），退出码 0 表示全部通过。
它会在 `verify-run/` 下生成全部持久化产物并覆盖以下 44 项检查：

| 阶段 | 覆盖内容 |
| --- | --- |
| 0 | 初始难压缩大值合计 ≥ 1 MiB；>100 次变更；最终只留 1–4 处短键差异 |
| 1 | 三实例独立进程上线；持久化读取与实例实时读取都返回完整版本 |
| 2 | 分批放行的实例隔离；同键"创建时间晚的发布获胜" |
| 3 | 暂停拒绝新批次、暂停前已放行批次继续交付、继续后批次恢复 |
| 4 | 撤回只移除该发布影响，其他发布继续生效 |
| 5 | 实例断联时仍能读到完整的、带版本的整份配置 |
| 6 | 迟到的低版本交付被实例拒绝，生效版本不回退 |
| 7 | 断联期 103 次目标变化；重连收敛且双向字节 ≤ 32 KiB（实测约 0.7 KiB） |
| 8 | 大值全部逐字节恢复；最终配置与夹具预测完全一致；真实差异恰为 4 个短键 |
| 9 | 中间件与实例双双 `SIGKILL` 后恢复，状态无撕裂、目标重新收敛 |
| 10 | 确认丢失后同连接自愈；新增键未确认又放行删除自动收敛；状态同时显示最近确认与待确认目标；落后确认持久化且重启可查、不回退水位；批次进度只计实际覆盖；撤回批次不计待确认 |

输出包含可读的**批次进度表**、**逐实例配置核对结果**和**传输字节数**，例如：

```
[10] online reconciliation: lost confirmations converge without manual action
  ✓ lost confirmation re-converged on the same connection (no restart, no manual step)
  ✓ add-then-delete converges to the final target with the key removed ...
  ✓ late confirmation never rolls the publisher watermark back ...

================ summary ================
checks passed=44 failed=0
reconnect bytes for svc-c: 691 total (instance->server 362 B, server->instance 329 B; budget 32768)
elapsed=6476ms (budget 80000ms)
```

查看夹具本身：

```bash
npm run fixtures                      # 打印夹具摘要
node dist/fixtures-cli.js --out /tmp/fixture   # 导出初始配置与场景说明
```

---

## 5. 关键设计取舍

- **为什么用 diff 而不是版本号重放？** 版本号重放会把断联期的每次旋转
  （4 KiB 随机大值）都重新发一遍，103 次就远超 32 KiB。直接对"实例当前
  整份内容"和"目标整份内容"做净 diff，旋转后又恢复的大值根本不出现在线上。
- **为什么 blob 按 sha256 内容寻址？** 不同版本若内容相同（例如撤回后回到
  早先配置）会自然去重；diff 基线也可以直接靠实例上报的摘要反查，无需信任
  实例自报的版本号。
- **为什么同版本确认是幂等的？** 实例初始就在 v0，首条消息必然是
  "目标 v0 = 当前 v0"的确认；把它误判成回退会导致永远无法完成首次握手。
  真正的回退判定是 `targetVersion < 当前版本`（或等版本但摘要不一致）。
- **为什么确认可以落后于目标，却不能回退水位？** 确认丢失或重连竞争时，
  到达的 ack 常对应一个比当前目标更旧的版本。拒绝它会让该次交付永远无法
  记账；正确做法是接受任何指向"已分配快照"的确认并持久化，但确认水位
  （`ackedVersion`）与各批次进度只允许前进，因此迟到确认只补缺口、不回退。
- **为什么按版本记录 coverage 而不是"放行即待确认"？** 一次目标快照只折叠
  了当时已放行且未撤回的发布。确认某个版本时只标记该版本真正覆盖的批次，
  后来才放行的发布不会被一次旧确认冒领，撤回的发布也不再挂在待确认里。
- **为什么 ack 要带实例当前版本/摘要？** 服务端据此在同一条连接上得知实例
  的真实内容，被拒绝的交付或丢失的确认都能立即触发一次新的净 diff 对账，
  不必等实例断开重连，也不需要值班员人工介入。
- **为什么控制握手不回包？** 控制连接保持严格的"一请求一响应"，客户端读到
  第一帧就一定是业务结果，避免握手包与业务包错位。
