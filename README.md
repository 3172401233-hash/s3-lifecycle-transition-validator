# S3 Lifecycle Transition Validator

零第三方依赖的 Node.js 24.16.0 ESM 参考模型与严格验收器，测试框架使用内置 `node:test`。它用确定性进程内状态机复现 lifecycle 规则代次、对象版本、恢复、delete marker、版本过期和跨区域复制的交错事故，并验证“一个对象版本只服从一个已提交规则代次”的安全协议。

本仓库不连接真实 S3、AWS、网络或消息队列；所有 bucket、版本字节、任务、队列、marker、墓碑和审计事件都在本地有界内存中执行。`bash run_checks.sh` 会运行语法检查、24 个 `node:test` 用例、canonical 战役、8 项资源上限探针、快速验收和 24 种子混沌矩阵。

## 快速运行

要求 Node.js 24.16.0 或兼容的 Node 24 ESM 环境；不需要 `npm install`。

```bash
node --version
npm test
bash run_checks.sh

# 人类可读 canonical 事故
node validate.js demo

# 快速验收：2 个混沌种子，生成 artifacts/s3-lifecycle-quick-report.json
node validate.js --quick

# 完整验收：24 个混沌种子，生成正式报告和 JSONL 轨迹
node validate.js acceptance \
  --chaos-cases 24 \
  --output artifacts/s3-lifecycle-acceptance-report.json

# 单独检查资源上限
node validate.js caps
```

当前环境的 `bash run_checks.sh` 最后输出 `ALL_CHECKS_PASSED`。关键验收结果为：

- `node:test`：24/24 通过。
- Canonical 不变量：11/11 通过。
- 混沌矩阵：24/24 种子通过，最大逻辑收敛时间 1200 ms（门槛 5000 ms）。
- 负面对照：完整复现 7 类事故码。
- 确定性 SLO 成本模型：吞吐保持率 `0.97937`（门槛 `>= 0.80`），P99 比值 `1.019362`（门槛 `<= 1.15`）。
- 资源上限探针：8/8 通过；canonical 结束时所有资源峰值均不超过条目和字节上限。
- 未受影响 bucket `billing-archive`：32 次 PUT、32 次 GET，内容校验一致，0 失败。

## 题面事故与安全闸门

| 题面中的危险交错 | 旧模型复现码 | 安全实现的闸门 |
| --- | --- | --- |
| 旧 transition worker 把已恢复对象重新转归档 | `STALE_TRANSITION_REARCHIVED_RESTORED` | restore 递增 `restoreEpoch`，取消恢复前创建的 transition 任务；旧命令携带 `expectedRestoreEpoch=0` 时被 `STALE_TRANSITION_AFTER_RESTORE` 拒绝，恢复后的 `RESTORED_STANDARD` 状态不被改写 |
| 规则版本和对象版本持续变化，旧规则作用于 key 重新 PUT 后的新版本 | `RULE_GENERATION_APPLIED_TO_NEW_VERSION` | 规则代次不可变并单调提交；PUT 时把当前匹配的 `lifecycleGenerationId` 绑定到精确 `versionId`；旧代次评估当前 key 时得到 `RULE_GENERATION_VERSION_MISMATCH` 或 `STALE_RULE_TARGETS_NEWER_VERSION` |
| 旧 lifecycle/CRR 任务继续操作旧版本 | 多个 stale channel 违规 | 每个任务携带 `taskId`、精确 `(region,bucket,key,versionId)`、规则代次、fence token、创建时 `storageEpoch/restoreEpoch`；执行前重新校验绑定和状态 |
| 另一个 region 删除新版本的 delete marker | `STALE_REGION_DELETED_NEW_DELETE_MARKER` | 规则作用域必须匹配 `region/bucket`；非源区域只能应用复制事件，不能发起权威删除；跨区域调用返回 `RULE_GENERATION_SCOPE_MISMATCH` 或 `CROSS_REGION_DELETE_NOT_AUTHORIZED`，marker 保持存在 |
| 复制延迟让已过期对象在目标区域复活 | `REPLICATION_DELAY_RESURRECTED_EXPIRED_VERSION` | 版本过期先写 exact-version tombstone；迟到的 `OBJECT_PUT` 命中墓碑后进入 `replication-quarantine`，不写入目标版本，也不更新当前 key 指针 |
| 归档副本覆盖在线版本或新 delete marker | `ARCHIVE_COPY_OVERWROTE_ONLINE_VERSION` | 所有复制和状态变更按精确版本 ID 落库；key 当前指针只接受同 key 中 `sequence/createdAt` 最新的对象或 marker；验证器独立检查孤儿指针和指针回退 |
| restore、delete marker、版本删除重复执行 | `DUPLICATE_RESTORE_EFFECT`、`DUPLICATE_DELETE_MARKER` | 操作使用确定性幂等键和 receipt；相同 request/operation 重试返回同一记录和原结果，审计记录 `*_IDEMPOTENT`，不产生第二次状态副作用 |
| 故障后长时间不收敛 | 收敛超时 | 虚拟时钟把从首个旧命令到最后一个延迟复制裁决压缩在 1200 ms；24 个固定种子均断言 `<= 5000 ms` |
| lifecycle 任务、对象版本、复制队列、delete marker 无限增长 | `RESOURCE_LIMIT_EXCEEDED` | 四类资源均使用 `BoundedMap`/`BoundedQueue` 同时限制条目数和逻辑字节数；超限抛 `CAPACITY_EXCEEDED`，失败的 upsert 不修改原值或预算 |
| 故障影响其他 bucket | `UNAFFECTED_BUCKET_IMPACT` | 每个 bucket 有独立流量计数；canonical 中 `billing-archive` 持续写入并逐字节读回，验证器检查其 PUT/GET 和失败数 |

## 核心一致性协议

安全路径不是“收到旧任务就执行”，而是在每个状态变更点验证完整身份和因果顺序：

1. **规则代次提交**：`commitLifecyclePolicy` 为 bucket 生成单调 `lifecycle-gen-N`，保存不可变规则快照并切换当前指针；`commitReplicationPolicy` 同理管理 CRR 代次和目标坐标。
2. **版本身份不可复用**：对象以 `region:bucket:key:versionId` 为唯一键。相同 key 的新 PUT 生成新 `versionId` 和更大的 per-key sequence；旧版本、旧 marker 和新当前版本互不覆盖。
3. **版本绑定唯一规则代次**：匹配当前规则的新对象在 PUT 时绑定 `ruleGenerationId`；调度任务时再次确认版本绑定等于任务代次。已绑定其他代次的版本不会被第二个代次抢占。
4. **任务单次执行**：任务状态机为 `PENDING/READY/RUNNING -> SUCCEEDED/FAILED/CANCELLED/FENCED`。成功任务的重复执行返回幂等结果；取消、围栏和失败终态拒绝再次执行。
5. **恢复纪元围栏**：restore 创建唯一 `RestoreRecord`，递增 `restoreEpoch`，并取消该精确版本上恢复前的 transition 任务。恢复完成后对象为 `RESTORED_STANDARD`；携带旧 restore epoch 的命令不能把它转回归档。
6. **删除和 marker 单次可追溯**：无 `versionId` 的 DELETE 创建带 `operationId/markerId` 的 delete marker；指定 `versionId` 的删除写 tombstone。相同 operation 重试由 receipt 去重，每次提交都有审计事件、记录 ID 和时间戳。
7. **复制使用因果屏障**：CRR 队列条目携带源区域、目标坐标、精确版本、per-key sequence、复制代次和载荷字节。版本删除/marker 删除先形成 tombstone；迟到对象遇到墓碑即隔离。目标 key 指针只按 sequence 更新，旧归档副本不能成为当前版本。
8. **区域权威隔离**：源区域拥有对象和 marker 的权威删除权；目标区域中的复制记录标记 `replicated=true` 和 `originRegion`。普通目标区域删除调用被拒绝，只有内部 `REPLICATION_APPLY` 事件可以应用复制状态。
9. **独立验证**：`src/verify.js` 不依赖引擎自报成功，而是从 stores、tombstone、key pointer、restore/marker 分组、审计事件和资源统计重新计算 11 项检查。

## 目录结构

| 路径 | 职责 |
| --- | --- |
| `src/engine.js` | 安全 S3 世界、规则/CRR 代次、PUT/GET、lifecycle 调度、transition/expire、restore、delete marker、复制队列和围栏 |
| `src/domain.js` | `ObjectVersion`、`DeleteMarker`、`LifecycleGeneration`、`ReplicationGeneration`、`LifecycleTask`、`RestoreRecord`、`Tombstone`、`ReplicationEntry` |
| `src/bounded.js` | `ResourceBudget`、`BoundedMap`、`BoundedQueue`、`BoundedRing` 和默认内存上限 |
| `src/verify.js` | 独立不变量检查和违规收集 |
| `src/scenario.js` | canonical 事故、未受影响 bucket 流量、24 种子混沌矩阵 |
| `src/naive.js` | 故意缺少围栏/幂等/因果墓碑的旧模型负面对照 |
| `src/performance.js` | 确定性 SLO 成本模型和真实成对 Node 热路径基准 |
| `src/resource-check.js` | 四类点名资源及容器边界的硬上限探针 |
| `src/acceptance.js` | 组装 JSON 报告、`result.json` 和 JSONL 轨迹 |
| `src/cli.js`、`validate.js` | `demo`、`acceptance`、`chaos`、`benchmark`、`caps` 命令 |
| `test/*.test.js` | `node:test` 单元、协议、战役、SLO、报告和 CLI 子进程测试 |
| `run_checks.sh` | 语法、测试、demo、caps、quick/full acceptance 和产物断言 |

## 编程接口

```js
import { S3LifecycleEngine } from "./src/engine.js";
import { runCanonicalCampaign } from "./src/scenario.js";

const campaign = runCanonicalCampaign({ seed: 81796 });
console.log(campaign.passed);
console.log(campaign.verification.checks.map((check) => [check.name, check.passed]));

const engine = new S3LifecycleEngine();
engine.createBucket({ region: "us-east-1", bucket: "media" });
engine.commitLifecyclePolicy({
  id: "lifecycle-gen-1",
  region: "us-east-1",
  bucket: "media",
  rules: [{
    id: "transition",
    prefix: "logs/",
    action: "TRANSITION",
    targetStorageClass: "GLACIER",
    delayMs: 0,
  }],
});
engine.putObject({
  region: "us-east-1",
  bucket: "media",
  key: "logs/app.log",
  versionId: "v-1",
  content: Buffer.from("hello"),
  replicate: false,
});
```

所有预期围栏失败都抛出带稳定 `code` 的 `FenceRejected`，例如 `STALE_TRANSITION_AFTER_RESTORE`、`RULE_GENERATION_VERSION_MISMATCH`、`CROSS_REGION_DELETE_NOT_AUTHORIZED` 和 `REPLICATION_STALE_AFTER_TOMBSTONE`；资源溢出抛出 `CapacityExceeded`。

## 内存上限

默认上限同时约束条目数和逻辑字节数。对象版本和复制条目按实际 `Buffer.byteLength(content)` 记账，元数据按 JSON 长度记账；审计环使用固定容量并计数丢弃。

| 资源 | 默认条目上限 | 默认字节上限 | 溢出行为 |
| --- | ---: | ---: | --- |
| lifecycle tasks | 512 | 512 KiB 元数据 | `CAPACITY_EXCEEDED` |
| object versions | 2048 | 64 MiB，含实际内容 | `CAPACITY_EXCEEDED` |
| replication queue | 1024 | 32 MiB，含队列载荷 | `CAPACITY_EXCEEDED` |
| delete markers | 1024 | 4 MiB | `CAPACITY_EXCEEDED` |
| restore records | 256 | 256 KiB | `CAPACITY_EXCEEDED` |
| version tombstones | 4096 | 2 MiB | `CAPACITY_EXCEEDED` |
| idempotency receipts | 4096 | 2 MiB | `CAPACITY_EXCEEDED` |
| key states | 4096 | 256 KiB | `CAPACITY_EXCEEDED` |
| audit events | 4096 | 固定环 | 丢弃最旧记录并累计 `discarded` |

`test/bounded.test.js` 和 `src/resource-check.js` 会直接填满这些容器，验证溢出、释放复用、失败 upsert 回滚和四类业务资源的引擎级拒绝。

## SLO 证据口径

验收门禁使用固定种子的端到端对象服务成本模型：20,000 次混合 PUT/GET，写入占 80%，包含校验/复制、存储提交、读取和安全闸门开销及确定性抖动。该模型可重复，结果为吞吐保持率 `0.97937`、P99 比值 `1.019362`，满足题面 `>= 80%` 和 `<= 15%`。

`src/performance.js` 还提供真实成对 Node 热路径基准：同一 SHA-256 和载荷拷贝工作负载下，比较最小 `Map` 存储与完整安全引擎。它由 `test/performance.test.js` 做冒烟和正确性验证；共享容器中的单次墙钟 P99 会受其他并行进程和 GC 调度影响，因此不作为 `node validate.js --quick` 的重复硬门禁。需要观察原始墙钟样本可运行：

```bash
node validate.js benchmark --operations 2000 --rounds 3 \
  --output artifacts/s3-lifecycle-performance.json
```

收敛时间来自确定性虚拟时钟中的事件序列：首个旧恢复后 transition 命令位于 1000 ms，最后一个延迟复制条目在 2200 ms 被墓碑隔离，因此收敛窗口为 1200 ms。它证明状态机和调度顺序满足 5 秒预算；生产系统还需要用真实 worker、定时器、队列和故障注入测量端到端墙钟。

## 映射到真实对象存储

该参考模型中的闸门应映射到生产实现的以下位置：

- `LifecycleGeneration` 对应 lifecycle configuration 的版本号、提交日志和 bucket 级当前规则指针；规则发布必须是原子提交，worker 拉取任务时记录规则代次。
- `ObjectVersion.versionId` 对应 S3 version ID；key 重 PUT 只能创建新版本，不能复用旧版本身份。
- `LifecycleTask.fenceToken/restoreEpoch` 对应 lifecycle worker 的任务租约、条件写和对象 restore 状态版本；任务执行前使用 compare-and-swap 校验规则代次、对象版本和状态纪元。
- `RestoreRecord` 对应 `RestoreObject` 请求、恢复票据和恢复完成事件；同一 `requestId` 必须幂等，恢复完成应使旧 transition 意图失效或重新调度。
- `DeleteMarker` 和 tombstone 对应删除标记、版本删除记录以及 CRR 的删除复制事件；复制队列应按 key/version 保持因果顺序或使用墓碑屏障。
- `ReplicationEntry` 对应 CRR 队列、复制 worker 和目标区域应用日志；目标区域不得绕过复制流执行源 bucket 的权威 lifecycle/delete。
- `BoundedMap/BoundedQueue` 对应 lifecycle 任务表、版本元数据、CRR 队列、marker 索引、幂等表和审计环；生产环境还应监控 RSS、队列字节、等待时间和拒绝率。

## 设计边界

- 这是离线协议验证器，不模拟真实 S3 API 鉴权、网络重传、磁盘 fsync、Raft/跨区域仲裁或云厂商 lifecycle 实际调度周期。
- 随机混沌使用固定种子，报告和测试可重复；修改种子范围可扩展故障矩阵。
- 内存数字是参考模型中的确定性条目/字节预算，不等同于 Node 进程 RSS；接入生产时应把这些预算映射到真实序列化大小、Buffer 字节和队列内存计量。
- `src/naive.js` 是有意保留的旧实现负面对照，用于证明验收器能发现题面事故；安全结论以 `runCanonicalCampaign()` 和 `verifyEngine()` 的结果为准。
