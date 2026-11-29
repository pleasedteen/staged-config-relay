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

每个实例把 `{ schemaVersion, version, digest, digestV1, config }` 作为**一整份生效配置**原子落盘。
断联期间继续对外提供这份本地配置；重连后上报版本号、当前摘要（无歧义的 v2）以及
为旧版中间件保留的 v1 摘要。所有配置都存放在**无原型对象**上，因此 `__proto__`
这类特殊键也只是普通自有键，设置、删除、落盘、上线都按原文交付，不会污染
`Object.prototype`。

### 1.3 折叠规则（每个实例独立）

```
生效配置 = 初始配置
          ⊕ 所有"已对该实例放行 且 未撤回"的发布
            按发布创建时间从早到晚叠加，同键以创建时间较晚的发布为准
```

- 暂停：只是不允许**新的批次放行**；暂停前已经放行的批次照常交付。
- 撤回：把该发布从折叠集合里移除并重算目标，其他发布的影响原样保留。
- 每次目标内容真正变化才分配一个新的单调递增版本号（内容不变则复用版本）。
  内容是否相同由**无歧义的 v2 摘要**判定：旧版摘要下被合并的两份不同配置，
  现在会得到两个不同的、随内容单调推进的版本。

### 1.4 摘要与协议代际

- **v1 摘要（旧）**：`sha256("K:"+k+"\u0000V:"+v+"\u0000" ...)`。分隔仅靠标记字符串，
  键或值里若本身含有标记，两份**不同**配置可能得到同一摘要（可构造的真实歧义）。
  仅为与未升级对端互通而保留。
- **v2 摘要（现行）**：对排序后的每个键写入
  `uint32BE(键长) || 键UTF8 || uint32BE(值长) || 值UTF8` 再求 sha256。
  显式长度使编码**单射**：NUL、分隔符、`__proto__`、嵌入标记文本都无法被重解析成帧，
  不同配置必有不同摘要；键顺序仍不影响结果。

线上消息在原 `digest`（v1）之外新增可空的 `digestV2` / `targetDigestV2` 字段与
`protocolVersion`。新版对端两种摘要都填，旧版对端不填 v2 字段——**发布端和实例
任一侧都可以先升级**：

- 新中间件 + 旧实例：以 v1 摘要对账，普通配置照常交付，全量配置逐值一致；
- 旧中间件 + 新实例：新实例同时上报 v1，旧中间件只看 v1，行为与升级前一致；
- 两侧都为新版：以无歧义 v2 摘要做等值判定与基线反查。

### 1.5 原地升级（不重置实例）

中间件的 `state.json` 带 `schemaVersion`。启动时若发现检查点是旧 schema（或与事件数
不一致），直接**重放 `events.log`** 重建出 schema-2 状态并原子重写检查点：事件历史
是唯一事实来源，不改动任何事件。重放后，曾被旧摘要合并的不同内容按发布创建顺序
展开为各自的版本；实例已确认的版本号仍指向其原始配置，实例无需重置。实例侧加载
旧 state 文件时本地重算 v2 摘要并把文件自愈为 schema 2，版本号与生效配置不变。

### 1.6 重连对账协议（保证传输极小）

帧格式统一为 `uint32 BE 长度 + UTF-8 JSON`，每个帧的 4 字节头也计入字节。

1. 实例连接后发 `hello { version, digest(v1), digestV2, protocolVersion }`。
2. 服务端比对摘要（新版用 v2，旧版对端退回 v1 并以实例自报版本交叉校验）：
   - 摘要已等于目标 → 只回一个**确认型 reconcile**（不带任何配置数据）；
   - 否则按摘要找到实例当前内容对应的快照，与目标快照做 **直接 diff**，
     只发送净差异（增 / 改 / 删的键）；
   - 摘要无法识别的极端情况，退化为发送**一整份快照**（仍有界）。
3. 实例本地应用 diff，重新计算摘要，与目标摘要一致后原子落盘并回 `ack`。
4. **版本严格单调**：任何 `targetVersion <= 当前版本` 的迟到交付都被拒绝
   （回一个 `rejected ack`，本地状态不变）。同版本同摘要的确认型消息是幂等的。

> 因为是"当前内容 → 目标内容"的净 diff，断联期间哪怕发生了上百次目标变更，
> 只要最终大值都恢复了，重连时就只传输真正剩下的短键差异。验证场景里
> 103 次变更后的重连，双向应用层字节合计只有 **587 字节**（预算 32 KiB）；
> 两种升级顺序下的混跑重连分别为 763 / 675 字节，同样远低于预算。

---

## 2. 目录结构

```
config-distributor/
├── package.json            # 仅 TypeScript / @types/node 两个开发依赖
├── tsconfig.json
├── verify.sh               # 一条命令跑两套完整验证（< 80 秒）
├── src/
│   ├── rng.ts              # 固定种子的 mulberry32 随机数（可复现夹具）
│   ├── fixtures.ts         # 初始配置 / 102 次旋转 / 恢复发布 的确定性夹具
│   ├── protocol.ts         # 领域模型与全部线上消息类型（v1/v2 双摘要）
│   ├── frames.ts           # 长度前缀 JSON 帧 + 双向字节计量
│   ├── util.ts             # v1/v2 摘要、无原型配置、diff、原子写等
│   ├── store.ts            # 事件溯源存储、折叠、版本、快照与原地迁移
│   ├── server.ts           # 中间件核心：代理连接 + 控制连接 + 对账
│   ├── server-main.ts      # 中间件进程入口
│   ├── instance.ts         # 模拟服务实例（可独立重启、断联续用、自愈升级）
│   ├── instance-main.ts    # 实例进程入口
│   ├── control-client.ts   # 控制面 TCP 客户端
│   ├── cli.ts              # 值班员命令行
│   ├── fixtures-cli.ts     # 查看 / 导出夹具
│   ├── verify.ts           # 端到端验证器（36 项检查）
│   └── upgrade-verify.ts   # 混跑 / 原地升级 / 双序预算验证器（27 项检查）
├── legacy/                 # 升级前 generation-1 源码（从升级前 git 历史原样导出）
│   ├── tsconfig.json
│   └── src/*.ts            # 编译为 legacy/dist，供升级验证器驱动真实旧进程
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
# 等价于：npm run build && npm run build:legacy
#         && node dist/verify.js && node dist/upgrade-verify.js
```

固定种子、完全可复现，约 **15 秒**完成（预算 180 秒），退出码 0 表示全部通过。
产物分别落在 `verify-run/` 与 `upgrade-run/`。

**第一套 `verify.js`（36 项）** 在原有 30 项场景之外，新增特殊键保真阶段，覆盖：

| 阶段 | 覆盖内容 |
| --- | --- |
| 0 | 初始难压缩大值合计 ≥ 1 MiB；>100 次变更；最终只留 1–4 处短键差异 |
| 1 | 三实例独立进程上线；持久化读取与实例实时读取都返回完整版本 |
| 2 | 分批放行的实例隔离；同键"创建时间晚的发布获胜" |
| 2b | `__proto__` 作为普通自有键的设置/删除；含分隔符/NUL/换行的键值逐字往返；无原型污染 |
| 3 | 暂停拒绝新批次、暂停前已放行批次继续交付、继续后批次恢复 |
| 4 | 撤回只移除该发布影响，其他发布继续生效 |
| 5 | 实例断联时仍能读到完整的、带版本的整份配置 |
| 6 | 迟到的低版本交付被实例拒绝，生效版本不回退 |
| 7 | 断联期 103 次目标变化；重连收敛且双向字节 ≤ 32 KiB（实测约 0.8 KiB） |
| 8 | 大值全部逐字节恢复；最终配置与夹具预测完全一致；真实差异恰为 4 个短键 |
| 9 | 中间件与实例双双 `SIGKILL` 后恢复，状态无撕裂、目标重新收敛 |

**第二套 `upgrade-verify.js`（27 项）** 同时驱动 `legacy/dist`（升级前真实旧代码）
与 `dist`（现行代码）两个代际的真实 OS 进程，覆盖：

| 阶段 | 覆盖内容 |
| --- | --- |
| 0 | 手工构造的两份配置确实在 v1 下撞摘要、在 v2 下不撞 |
| A | 旧版舰队产生含"被合并摘要"的真实历史并落盘 |
| B | 中间件先升级：纯重放事件日志原地迁移，检查点升级为 schema 2；被合并配置展开为不同单调版本；已安装版本号仍指向原配置 |
| C | 新中间件 + 旧实例混跑：旧实例凭 v1 对账到迁移后目标，普通配置逐值交付 |
| D | 旧实例原地升级：state 文件自愈为 schema 2、版本不重置，按 v2 精确收敛 |
| E | 曾被旧摘要合并的发布目标按原发布顺序收敛；旧发布仍可按创建顺序选择性撤回 |
| F | 实例先升级 + 旧中间件：新实例只靠 v1 也能交付，全量配置跨代逐值一致；两侧都升级后按 v2 精确收敛 |
| G | 两种升级顺序下，基于已知旧配置的小差异重连双向字节均 ≤ 32 KiB（实测 587 / 763 / 675 字节） |

输出包含可读的**批次进度表**、**逐实例配置核对结果**和**传输字节数**，例如：

```
[7] 103 target changes while disconnected then bounded reconnect
  ✓ disconnected instance accumulated >100 pending target versions
  ✓ reconnect bidirectional application bytes <= 32 KiB
  ✓ the large payload never crossed the wire ...

================ summary ================
checks passed=36 failed=0
reconnect bytes for svc-c: 847 total (instance->server 434 B, server->instance 413 B; budget 32768)
elapsed=4700ms (budget 80000ms)
```

第二套验证器的关键输出（混跑、两种升级顺序）：

```
[G] small-diff reconnect stays within 32 KiB in both upgrade orders
    server-first reconnect: 587 B total (...; budget 32768)
    instance-first reconnect (legacy server): 763 B total (...; budget 32768)
    double-upgrade reconvergence: 675 B total (...; budget 32768)
================ summary ================
checks passed=27 failed=0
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
  实例自报的版本号。现行 blob 名是无歧义的 v2 摘要；旧数据目录里的 v1 blob
  在重放迁移时按 v2 重新落盘，旧文件不会被新摘要覆盖。
- **为什么升级到 v2 摘要而不是修补 v1？** v1 的歧义来自"标记字符串拼进哈希流"
  这一编码本身，任何不含长度的转义方案要么仍可构造碰撞，要么会改变既有摘要值。
  v2 用 `uint32` 长度前缀让编码单射，同时**保留 v1 摘要作为辅助字段**，于是新版
  能与未升级对端互通，迁移期不必停机或重置。
- **为什么配置统一用无原型对象？** `Record<string,string>` 落在普通对象上时，
  `__proto__` 的赋值会走 setter 污染原型、读取也可能命中原型链。所有配置在入口
  经 `normalizeConfig` 拷到 `Object.create(null)` 的对象上，特殊键从此与普通键
  行为完全一致；事件日志里的配置在重放时也会被规范化。
- **为什么原地迁移靠重放事件而不是改写检查点？** 事件日志是唯一事实来源，重放是
  确定性纯函数：旧检查点直接弃用，重建结果天然与历史一致，也顺带修好了旧摘要
  合并的版本。实例侧不参与服务端迁移，只在下次启动时本地自愈自己的 state 文件，
  已安装版本号与生效配置都不变。
- **为什么同版本确认是幂等的？** 实例初始就在 v0，首条消息必然是
  "目标 v0 = 当前 v0"的确认；把它误判成回退会导致永远无法完成首次握手。
  真正的回退判定是 `targetVersion < 当前版本`（或等版本但摘要不一致）。
- **为什么控制握手不回包？** 控制连接保持严格的"一请求一响应"，客户端读到
  第一帧就一定是业务结果，避免握手包与业务包错位。
