//! 统一的边模型：成功边与失败边共享完全对称的流式构造、路由模式与零拷贝热路径。
//!
//! 四个正交维度：
//! 1. 源起点：[`Edge::from`] 接收注册节点返回的 `&NodeKey`，可复用构造多条边
//! 2. 触发与目标：`.success_to(dst)` 传递 `Src::Out`，`.error_to(dst)` 传递 [`Failed<Src::In>`]。
//!    普通目标传节点，JOIN 目标传 `(节点, 槽位)`。
//! 3. 过滤与转换：可选 `.when(pred)` 与 `.map(transform)`
//! 4. 分发箭头（`1|N × Shared|Isolated` 完整 2×2 对称矩阵）：
//!    - `->`（`.direct()`）：单值，共享作用域
//!    - `->!`（`.isolated()`）：单值，建立独立子图作用域
//!    - `->*`（`.expand()`）：展开 `Vec<T>`，共享作用域
//!    - `->+`（`.expand_isolated()`）：展开 `Vec<T>`，每项建立独立子图作用域

mod builder;
mod planner;

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use planner::EdgePlanner;

use crate::node::{EdgeSlot, NodeError, TypeFingerprint};

/// 边的路由与分发模式（单值/列表 × 共享/隔离作用域的完整 2×2 对称矩阵）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeMode {
    /// `->` 整份传递一个目标输入（共享作用域）。
    Direct,
    /// `->!` 整份传递一个目标输入（进入独立新子图作用域）。
    IsolatedDirect,
    /// `->*` 共享作用域展开列表。
    SharedExpand,
    /// `->+` 按列表元素建立独立子图作用域。
    IsolatedExpand,
}

impl EdgeMode {
    pub const fn is_isolated(self) -> bool {
        matches!(self, Self::IsolatedDirect | Self::IsolatedExpand)
    }

    pub const fn is_expand(self) -> bool {
        matches!(self, Self::SharedExpand | Self::IsolatedExpand)
    }
}

/// 失败边的统一源载荷：与成功边的 `Src::Out` 对称，同时携带失败节点的原始输入与错误详情。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failed<In> {
    pub input: In,
    pub error: NodeError,
}

/// 边的触发类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EdgeKind {
    Success,
    Failure,
}

/// 边规划错误：确定性错误（反序列化/序列化类型不匹配），重试无意义。
#[derive(Debug, Clone, thiserror::Error)]
pub enum EdgeError {
    /// 成功边把 `src` 输出反序列化为 `SrcOut` 失败。
    #[error("edge {src}: bad src output: {detail}")]
    BadSrcOut { src: Arc<str>, detail: String },
    /// 失败边把失败节点输入反序列化为 `SrcIn` 失败。
    #[error("edge {src}: bad src input: {detail}")]
    BadSrcIn { src: Arc<str>, detail: String },
    /// 转换结果序列化为 `Value` 失败。
    #[error("edge {src}: serialize dst input: {detail}")]
    BadDstIn { src: Arc<str>, detail: String },
}

/// 统一的图边：构造期擦除具体载荷类型，保留端点、路由模式、目标槽位、端口指纹与规划行为。
pub struct Edge {
    src: Arc<str>,
    dst: Arc<str>,
    slot: Option<EdgeSlot>,
    mode: EdgeMode,
    src_type: TypeFingerprint,
    dst_type: TypeFingerprint,
    planner: EdgePlanner,
}

impl Edge {
    fn new(
        src: Arc<str>,
        dst: Arc<str>,
        slot: Option<EdgeSlot>,
        mode: EdgeMode,
        src_type: TypeFingerprint,
        dst_type: TypeFingerprint,
        planner: EdgePlanner,
    ) -> Self {
        Self {
            src,
            dst,
            slot,
            mode,
            src_type,
            dst_type,
            planner,
        }
    }

    pub fn kind(&self) -> EdgeKind {
        self.planner.kind()
    }

    pub fn src(&self) -> &str {
        &self.src
    }

    pub(crate) fn src_arc(&self) -> Arc<str> {
        self.src.clone()
    }

    pub fn dst(&self) -> &str {
        &self.dst
    }

    pub(crate) fn dst_arc(&self) -> Arc<str> {
        self.dst.clone()
    }

    pub(crate) fn slot(&self) -> Option<EdgeSlot> {
        self.slot
    }

    pub fn slot_key(&self) -> Option<&'static str> {
        self.slot.map(|slot| slot.key)
    }

    pub fn mode(&self) -> EdgeMode {
        self.mode
    }

    pub(crate) fn src_type(&self) -> TypeFingerprint {
        self.src_type
    }

    pub(crate) fn dst_type(&self) -> TypeFingerprint {
        self.dst_type
    }

    pub fn plan_success(&self, out: &Value) -> Result<Vec<Value>, EdgeError> {
        self.planner
            .plan_success(&self.src, self.mode.is_expand(), out)
    }

    pub fn plan_failure(&self, input: &Value, err: &NodeError) -> Result<Vec<Value>, EdgeError> {
        self.planner.plan_failure(&self.src, input, err)
    }
}
