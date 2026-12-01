//! 强类型 JOIN 输入槽位与通用汇合透传节点。
//!
//! 业务结构体通过 `#[derive(JoinInput)]` 声明字段槽位：
//! - 普通字段 `T`：单值必填槽（`MergeMode::Set`，`required = true`，禁止 `->*`）
//! - `Option<T>` 单值可选槽可接收 `T` 或 `Option<T>`。显式 `None` 写入 JSON `null`，
//!   零份贡献则按 Serde 的缺字段规则处理。类型别名需标注 `#[join(optional)]`。
//! - 普通字段用 `#[join(optional)]` 声明可选时，缺字段的值来自字段或容器的 Serde 默认值。
//!   带自定义反序列化函数的可选单值字段也需要默认值。
//! - `#[join(collect)] Vec<T>`：聚合必填槽（`MergeMode::Append`，`required = true`，允许 `->*`）
//! - `#[join(collect, optional)] Vec<T>`：聚合可选槽（`MergeMode::Append`，`required = false`，允许 `->*`）
//!
//! JOIN 就绪完全以**槽位满足度**与**作用域内上游状态**裁决：
//! 1. `Strict` 在未处理的上游最终失败时立即失败；`Settled` 接受上游失败并等待其余上游终结。
//! 2. 活跃上游等待：继续收集直到活跃上游终结。只等待彼此的封闭 JOIN 环以 `cyclic JOIN dependency` 失败；
//! 3. 槽位验收：所有上游终结后，检查全部必填槽位（`required == true`）是否已收到有效贡献 → 任一缺失则排队处理失败路由，全部满足则物化 `Append` 槽位并转 `pending`。
//!
//! 槽位语义天然支持条件分支 XOR-Merge（多条 `when(...)` 边汇聚到同一必填槽 `T`）、
//! 同节点混合写入必填与可选槽，以及 `on_error` 降级边兜底必填槽。
//! `Settled` 不放宽必填约束，也不生成业务降级值；允许缺失的字段仍须声明为可选。

use std::marker::PhantomData;

use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{Node, NodeError, TypeFingerprint};
pub use crate::task::MergeMode;

/// JOIN 对上游最终失败的处理方式；两种策略均保留必填槽位约束。
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinPolicy {
    /// 未处理的上游最终失败立即使 JOIN 失败。
    #[default]
    Strict,
    /// 等待全部上游终结，再以成功贡献验收必填槽位。
    Settled,
}

/// 单个 JOIN 输入字段的静态规格，由 `#[derive(JoinInput)]` 自动生成。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotSpec {
    pub key: &'static str,
    pub merge: MergeMode,
    /// 必填槽位在建图期须有入边覆盖，运行期所有上游终结后须至少收到一次贡献。
    pub required: bool,
    pub(crate) port_type: TypeFingerprint,
}

impl SlotSpec {
    #[doc(hidden)]
    pub fn new<T: 'static>(key: &'static str, merge: MergeMode, required: bool) -> Self {
        Self {
            key,
            merge,
            required,
            port_type: TypeFingerprint::of::<T>(),
        }
    }
}

/// 类型擦除后的边目标槽位信息。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EdgeSlot {
    pub key: &'static str,
    pub merge: MergeMode,
}

/// 指向 `In` 中某个字段的强类型槽位。可选单值槽允许用 `T` 为 `Option<T>` 贡献。
pub struct JoinSlot<In, Field, const OPTIONAL_SET: bool = false> {
    key: &'static str,
    merge: MergeMode,
    marker: PhantomData<fn(In) -> Field>,
}

impl<In, Field, const OPTIONAL_SET: bool> Copy for JoinSlot<In, Field, OPTIONAL_SET> {}
impl<In, Field, const OPTIONAL_SET: bool> Clone for JoinSlot<In, Field, OPTIONAL_SET> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<In, Item> JoinSlot<In, Item> {
    /// 单值槽位。
    pub const fn set(key: &'static str) -> Self {
        Self {
            key,
            merge: MergeMode::Set,
            marker: PhantomData,
        }
    }

    /// 聚合槽位（`#[join(collect)] Vec<T>`）。
    pub const fn append(key: &'static str) -> Self {
        Self {
            key,
            merge: MergeMode::Append,
            marker: PhantomData,
        }
    }
}

impl<In, Field> JoinSlot<In, Field, true> {
    /// 可选单值槽位，按字段的声明类型校验。
    pub const fn optional(key: &'static str) -> Self {
        Self {
            key,
            merge: MergeMode::Set,
            marker: PhantomData,
        }
    }
}

impl<In, Field, const OPTIONAL_SET: bool> JoinSlot<In, Field, OPTIONAL_SET> {
    pub const fn key(&self) -> &'static str {
        self.key
    }

    pub const fn merge(&self) -> MergeMode {
        self.merge
    }

    pub(crate) const fn edge_slot(&self) -> EdgeSlot {
        EdgeSlot {
            key: self.key,
            merge: self.merge,
        }
    }
}

/// 可作为 JOIN 节点输入的强类型结构体契约，通常由 `#[derive(JoinInput)]` 实现。
pub trait JoinInput: Serialize + DeserializeOwned + 'static {
    /// 按字段名暴露 [`JoinSlot`] 的零大小方法表。
    type Slots: Copy;

    fn slots() -> Self::Slots;

    fn slot_specs() -> Vec<SlotSpec>;
}

/// 通用强类型 JOIN 汇聚透传节点：验收 `T` 的字段槽位后原样向下游输出 `T`。
///
/// [`Self::new`] 使用 Strict 策略，[`Self::settled`] 等待上游终结后使用成功贡献。
pub struct JoinNode<T> {
    policy: JoinPolicy,
    marker: PhantomData<fn() -> T>,
}

impl<T> JoinNode<T> {
    /// 使用 Strict 策略，上游未处理的最终失败使 JOIN 失败。
    pub const fn new() -> Self {
        Self {
            policy: JoinPolicy::Strict,
            marker: PhantomData,
        }
    }

    /// 使用 Settled 策略；缺失的必填槽位仍会使 JOIN 失败。
    pub const fn settled() -> Self {
        Self {
            policy: JoinPolicy::Settled,
            marker: PhantomData,
        }
    }
}

impl<T> Default for JoinNode<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Ctx: Send, T: JoinInput + Send> Node<Ctx> for JoinNode<T> {
    type In = T;
    type Out = T;

    fn slots(&self) -> Option<Vec<SlotSpec>> {
        Some(T::slot_specs())
    }

    fn join_policy(&self) -> JoinPolicy {
        self.policy
    }

    async fn execute(&self, _ctx: &mut Ctx, input: Self::In) -> Result<Self::Out, NodeError> {
        Ok(input)
    }
}
