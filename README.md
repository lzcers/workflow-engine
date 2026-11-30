# workflow-engine

独立的**通用工作流引擎**：强类型节点、对称流式边模型、槽位驱动 JOIN、子图作用域隔离与 PostgreSQL / SQLite 双后端。
引擎不包含业务字段，适合由应用自行定义节点与任务上下文。

## 定位

- 公共 API 围绕 `graph`、`engine`、`workflow`、`task` 和 `dsl` 组织。
- 默认启用 SQLite；`pg` / `sqlite` feature 至少启用一个，也可同时启用。
- `Engine::new(url).await`（或宿主自建连接池后 `Engine::from_database(Database::from(pool))`）初始化存储与共享唤醒中枢（单轮询器覆盖多工作流，PostgreSQL 同时启用 `LISTEN/NOTIFY` 跨进程唤醒）。
- `engine.make(graph)`（或 `engine.make_with(graph, WorkerOptions)`）创建非泛型 `Workflow` 句柄并启动后台调度；支持 `submit`、`prepare_task` 与 `shutdown`。

## 公共模块

| 模块 | 职责 |
| --- | --- |
| [`graph`](src/graph) | `Graph`、`GraphBuilder`、节点 `Node`、上下文 `NodeContext`、`JoinNode`、统一流式边 `Edge` 与图描述 |
| [`engine`](src/engine.rs) | `Engine` 初始化共享存储与共享唤醒中枢（`WakeHub` / PG `LISTEN/NOTIFY`），暴露 `database()` 及 `make` / `make_with` |
| [`workflow`](src/workflow.rs) | 单图 `Workflow` 入口预检提交（`submit` / `prepare_task`）、`shutdown()` 优雅停机与 `WorkerOptions` |
| [`task`](src/task) | 任务输入 `Task`、快照 `TaskRecord`、状态 `TaskStatus` 与运行句柄 `RunHandle` |
| [`dsl`](src/dsl.rs) | `workflow!` 宏将 `nodes` / `subgraph` / `edges` 展开为对称流式构图链，并做编译期类型接线校验 |

## 强类型槽位驱动 JOIN

业务结构体通过 `#[derive(JoinInput)]` 声明槽位（必填/可选完全由结构体定义单一决定，边上无需重复声明 `optional`）：

- 普通字段 `T`：单值必填槽（`MergeMode::Set`，`required = true`）
- `Option<T>` 是单值可选槽，可以直接接收 `T` 或 `Option<T>`。用 `#[join(optional)]` 标注的 `Option` 类型别名遵循相同规则。显式传入 `None` 会写入 JSON `null`。没有贡献时字段缺失，Serde 使用配置的默认值，通常为 `None`
- 普通单值字段用 `#[join(optional)]` 允许零份贡献，并用字段或结构体上的 `#[serde(default)]` 或 `#[serde(default = "...")]` 提供缺省值。使用 `with` 或 `deserialize_with` 的可选单值字段也需要 Serde 默认值
- `#[join(collect)] Vec<T>`：聚合必填槽（`MergeMode::Append`，`required = true`）
- `#[join(collect, optional)] Vec<T>`：聚合可选槽（`MergeMode::Append`，`required = false`）

DSL 用 Rust 字段名接线，累加输入时使用 Serde 的反序列化字段名，支持 `rename` 和 `rename_all`。派生宏跳过不参与反序列化的字段，对缺少独立槽位键的 `flatten` 字段和 `transparent` 结构体给出编译错误。可通过 `#[join(crate = my_engine)]` 自定义重导出路径。

通用节点 `JoinNode::<T>::new()` 默认采用 `JoinPolicy::Strict`。用 `JoinNode::<T>::settled()` 或在业务节点上覆写 `Node::join_policy()` 可选择 `JoinPolicy::Settled`。

JOIN 在首次收到槽位贡献时开始收集。同一作用域内，回边从上一轮 JOIN 实际派生的任务开启下一轮。

1. `Strict` 遇到本轮匹配的上游最终失败即进入失败处理。`Settled` 等待其余上游终结，再验收已收到的槽位。下游只沿未经过 `Settled` 的路径继承原始失败；如果 `Settled` 节点自身失败，其失败仍可继续传播。
2. 活跃上游等待：有活跃上游时继续收集。若一组 `collecting` JOIN 实例形成环，且全部活跃阻塞者都在环内，这些实例以 `cyclic JOIN dependency` 失败；
3. 槽位终态验收：所有上游终结后，全部 `required` 槽位均已收到贡献则转 `pending`，任一缺失则排队处理收集失败（天然支持 XOR-Merge 条件分支汇聚到必填槽 `T`、同节点混写必填与可选槽及 `on_error` 降级兜底）。

JOIN 收集失败时，worker 会调用 `NodeContext::on_error`。回调可以通过 `task.input` 读取已收集的字段，通过 `error` 读取失败原因。如果这些字段能反序列化成节点的 `In`，则照常规划 `on_error` 和 `when_error` 失败边。输入不完整且无法解码时，任务以 `failed` 结束。

## 子图与对称箭头

- `subgraph name { ... }` 声明运行期隔离作用域，进入时写 `scopes` 表，隔离并发子图实例和 JOIN。手写构图时，`.subgraph("batch.stage", "Stage")` 从完整 ID 推导出父级 `batch`，父级也须在图中声明。
- 手写注册成员时传入子图 ID 和局部节点名。例如 `builder.node_in_subgraph_with_key("batch.stage", "fetch", node, "抓取", "")` 返回新的构建器和标识为 `batch.stage.fetch` 的 `NodeKey`。根节点通过 `node_key` 或 `node_key_with` 注册。
- 四种箭头构成 `单值/列表 × 共享/隔离作用域` 完整 2×2 对称矩阵：

| 箭头 | 分发给目标的输入 | 作用域语义 | 收到空列表时 |
| --- | --- | --- | --- |
| `->` | 整份传递一个值 | 共享作用域 | 传递一份 `[]` |
| `->!` | 整份传递一个值 | 进入独立新子图作用域 | 传递一份 `[]` |
| `->*` | 展开 `Vec<T>` 每项 | 共享作用域 | 零份输入 |
| `->+` | 展开 `Vec<T>` 每项 | 每项进入独立新子图作用域 | 零份输入 |

- 手写 Rust 和 `workflow!` 都使用注册时返回的 `NodeKey` 接线。手写时可用 `let src = Edge::from(&a);` 复用源节点，例如 `src.success_to(&b).direct()` 或 `src.error_to((&j, j.slots().x())).direct()`。
- 无条件无转换的直连/展开边走零 serde 透传快路径；条件/转换边直接借用 `&Value` 反序列化。

## 外部事件触发与数据库

- 任何实现 `Node` 的节点均可通过 `fn trigger(&self) -> Option<Trigger>` 声明外部触发配置，包括有上游入边的节点和 JOIN 节点。事件到达后调用 `workflow.submit(node_id, payload)` 或 `Database::in_transaction(&mut tx).submit(workflow.prepare_task(node_id, payload)?)`。
- 引擎仅维护 2 张表：`tasks` 与 `scopes`（见 [`migrations/pgsql/0001_workflow_tasks.sql`](migrations/pgsql/0001_workflow_tasks.sql) 与 [`migrations/sqlite/0001_workflow_tasks.sql`](migrations/sqlite/0001_workflow_tasks.sql)）。
- 认领索引 `idx_tasks_claim(workflow_id, task_id) WHERE status IN ('pending', 'running')` 仅索引活跃行并原生按 `task_id` 有序；SQLite 写事务统一 `BEGIN IMMEDIATE`，时间列直接比较定长 UTC 文本（无 `julianday` 包装）。
- 扇出任务与独立作用域在 PG 使用 `UNNEST`、在 SQLite 使用分块多行 `VALUES` 批量写入；PG 结算按受影响 JOIN 的作用域深度做严格升序 `pg_advisory_xact_lock`（无受影响 JOIN 时免 advisory lock）。
- 生命周期钩子（`on_start` / `on_success` / `on_error`）收敛在 `NodeContext` 上实现一次即覆盖全图；提交后回调运行在独立 `JoinSet`，不占用并发执行槽，`shutdown()` 时统一排空。

## 开发与验证

```bash
cargo check --all-features
cargo test --all-features
```
