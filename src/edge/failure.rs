//! 失败边流式构造器：单向流水线（端点 → 可选 `when` → 可选 `map` → 分发箭头）。
//!
//! 与 [`super::success`] 完全对称，区别仅在于失败边的源载荷为失败节点的原始输入 `Src::In`，
//! 且 `when` / `map` 闭包额外接收 `&NodeError`：
//! - 均未附加：[`EdgePlanner::pass_through`]，零 serde 往返、零额外装箱；
//! - 仅附加 `when`：借用 `&Value` 反序列化一次判条件，命中后直接透传原 `&Value`（跳过重序列化）；
//! - 附加 `map`：反序列化一次 `SrcIn`，先判可选条件，命中后转换并按箭头序列化。

use std::{marker::PhantomData, sync::Arc};

use serde::{Serialize, de::DeserializeOwned};

use super::{
    Edge, EdgeKind, EdgeMeta,
    arrow::{Arrow, direct, isolated_direct, isolated_expand, shared_expand},
    planner::{EdgePlanner, deserialize_src, pass_through_value, serialize_inputs},
};
use crate::node::{JoinInput, JoinSlot, Node, NodeError, NodeKey};

type FailureCond<SrcIn> = Box<dyn Fn(&SrcIn, &NodeError) -> bool + Send + Sync>;
type FailureTrans<SrcIn, Payload> = Box<dyn Fn(&SrcIn, &NodeError) -> Payload + Send + Sync>;

// ============================================================================
// 源端点构造器（强类型 NodeKey / 动态节点名）
// ============================================================================

/// 从强类型 [`NodeKey`] 出发的失败边起点，编译期校验 `Src::In` 与目标输入类型接线。
pub struct CheckedFailureFrom<Ctx, Src: Node<Ctx>> {
    src: Arc<str>,
    marker: PhantomData<fn(Ctx) -> Src>,
}

impl<Ctx, Src: Node<Ctx>> CheckedFailureFrom<Ctx, Src> {
    pub(super) fn new(src: Arc<str>) -> Self {
        Self {
            src,
            marker: PhantomData,
        }
    }

    /// 指向普通目标节点。
    pub fn to<Dst: Node<Ctx>>(
        self,
        dst: &NodeKey<Ctx, Dst>,
    ) -> FailureEdgeBuilder<Src::In, Dst::In> {
        FailureEdgeBuilder::new(EdgeMeta::new(self.src, dst.arc_name(), None))
    }

    /// 指向强类型 JOIN 节点的指定槽位（用于失败降级贡献）。
    #[allow(clippy::wrong_self_convention)]
    pub fn to_slot<Dst, SlotItem>(
        self,
        dst: &NodeKey<Ctx, Dst>,
        slot: JoinSlot<Dst::In, SlotItem>,
    ) -> FailureEdgeBuilder<Src::In, SlotItem>
    where
        Dst: Node<Ctx>,
        Dst::In: JoinInput,
        SlotItem: Serialize + 'static,
    {
        FailureEdgeBuilder::new(EdgeMeta::new(
            self.src,
            dst.arc_name(),
            Some(slot.edge_slot()),
        ))
    }
}

/// 从动态/静态节点名出发的失败边起点，建图期通过类型指纹校验端口兼容。
pub struct FailureFrom<SrcIn> {
    src: Arc<str>,
    marker: PhantomData<fn() -> SrcIn>,
}

impl<SrcIn: DeserializeOwned + 'static> FailureFrom<SrcIn> {
    pub(super) fn new(src: Arc<str>) -> Self {
        Self {
            src,
            marker: PhantomData,
        }
    }

    /// 指向普通目标节点名。
    pub fn to<DstIn: Serialize + 'static>(
        self,
        dst: impl Into<Arc<str>>,
    ) -> FailureEdgeBuilder<SrcIn, DstIn> {
        FailureEdgeBuilder::new(EdgeMeta::new(self.src, dst.into(), None))
    }

    /// 指向 JOIN 节点名的指定槽位（用于失败降级贡献）。
    #[allow(clippy::wrong_self_convention)]
    pub fn to_slot<JoinIn, SlotItem: Serialize + 'static>(
        self,
        dst: impl Into<Arc<str>>,
        slot: JoinSlot<JoinIn, SlotItem>,
    ) -> FailureEdgeBuilder<SrcIn, SlotItem> {
        FailureEdgeBuilder::new(EdgeMeta::new(self.src, dst.into(), Some(slot.edge_slot())))
    }
}

// ============================================================================
// 阶段 1：可选过滤（when）→ 可进入转换（map）或直接分发（via / direct / expand）
// ============================================================================

/// 未附加转换的失败边构造器，可链式附加条件谓词、进入 `.map(...)` 或直接以箭头终结。
pub struct FailureEdgeBuilder<SrcIn, DstIn> {
    meta: EdgeMeta,
    cond: Option<FailureCond<SrcIn>>,
    marker: PhantomData<fn() -> DstIn>,
}

impl<SrcIn, DstIn> FailureEdgeBuilder<SrcIn, DstIn> {
    fn new(meta: EdgeMeta) -> Self {
        Self {
            meta,
            cond: None,
            marker: PhantomData,
        }
    }
}

impl<SrcIn: 'static, DstIn> FailureEdgeBuilder<SrcIn, DstIn> {
    /// 附加失败触发条件（接收原始输入 `&SrcIn` 与 `&NodeError`）；多次调用按 `&&` 顺序短路组合。
    pub fn when<F>(mut self, cond: F) -> Self
    where
        F: Fn(&SrcIn, &NodeError) -> bool + Send + Sync + 'static,
    {
        self.cond = Some(match self.cond {
            Some(prev) => Box::new(move |input, err| prev(input, err) && cond(input, err)),
            None => Box::new(cond),
        });
        self
    }

    /// 附加失败载荷转换函数（接收原始输入与错误），并进入仅可分发的终结阶段。
    pub fn map<Payload, F>(self, transform: F) -> MappedFailureEdgeBuilder<SrcIn, Payload, DstIn>
    where
        F: Fn(&SrcIn, &NodeError) -> Payload + Send + Sync + 'static,
        Payload: 'static,
    {
        MappedFailureEdgeBuilder {
            meta: self.meta,
            cond: self.cond,
            transform: Box::new(transform),
            marker: PhantomData,
        }
    }
}

impl<SrcIn, DstIn> FailureEdgeBuilder<SrcIn, DstIn>
where
    SrcIn: DeserializeOwned + 'static,
    DstIn: Serialize + 'static,
{
    /// 以指定分发箭头完成构边：无条件走零 serde 透传，有条件则反序列化判条件后透传原输入。
    pub fn via(self, arrow: Arrow<SrcIn, DstIn>) -> Edge {
        let mode = arrow.mode;
        let planner = match self.cond {
            None => EdgePlanner::pass_through(EdgeKind::Failure),
            Some(cond) => {
                let src = self.meta.src.clone();
                let is_expand = mode.is_expand();
                EdgePlanner::failure(move |input, err| {
                    let typed = deserialize_src::<SrcIn>(&src, input, EdgeKind::Failure)?;
                    if !cond(&typed, err) {
                        return Ok(Vec::new());
                    }
                    pass_through_value(&src, input, is_expand, EdgeKind::Failure)
                })
            }
        };
        self.meta.finish::<SrcIn, DstIn>(mode, planner)
    }
}

impl<DstIn> FailureEdgeBuilder<DstIn, DstIn>
where
    DstIn: DeserializeOwned + Serialize + 'static,
{
    /// `->` 单值直连（共享作用域）。
    pub fn direct(self) -> Edge {
        self.via(direct())
    }

    /// `->!` 单值隔离调用（进入独立子图作用域）。
    pub fn isolated(self) -> Edge {
        self.via(isolated_direct())
    }
}

impl<DstIn> FailureEdgeBuilder<Vec<DstIn>, DstIn>
where
    Vec<DstIn>: DeserializeOwned + 'static,
    DstIn: Serialize + 'static,
{
    /// `->*` 展开列表（共享作用域）。
    pub fn expand(self) -> Edge {
        self.via(shared_expand())
    }

    /// `->+` 展开列表（每项进入独立子图作用域）。
    pub fn expand_isolated(self) -> Edge {
        self.via(isolated_expand())
    }
}

// ============================================================================
// 阶段 2：已附加转换，仅允许以分发箭头终结（保证先过滤再转换的单向顺序）
// ============================================================================

/// 已附加 `.map(...)` 的失败边构造器，只接受分发箭头完成构边。
pub struct MappedFailureEdgeBuilder<SrcIn, Payload, DstIn> {
    meta: EdgeMeta,
    cond: Option<FailureCond<SrcIn>>,
    transform: FailureTrans<SrcIn, Payload>,
    marker: PhantomData<fn() -> DstIn>,
}

impl<SrcIn, Payload, DstIn> MappedFailureEdgeBuilder<SrcIn, Payload, DstIn>
where
    SrcIn: DeserializeOwned + 'static,
    Payload: 'static,
    DstIn: Serialize + 'static,
{
    /// 以指定分发箭头完成构边：仅反序列化一次 `SrcIn`，依次执行可选条件、转换与序列化。
    pub fn via(self, arrow: Arrow<Payload, DstIn>) -> Edge {
        let mode = arrow.mode;
        let src = self.meta.src.clone();
        let cond = self.cond;
        let transform = self.transform;
        let planner = EdgePlanner::failure(move |input, err| {
            let typed = deserialize_src::<SrcIn>(&src, input, EdgeKind::Failure)?;
            if let Some(cond) = &cond
                && !cond(&typed, err)
            {
                return Ok(Vec::new());
            }
            serialize_inputs(&src, (arrow.inputs)(transform(&typed, err)))
        });
        self.meta.finish::<SrcIn, DstIn>(mode, planner)
    }
}

impl<SrcIn, DstIn> MappedFailureEdgeBuilder<SrcIn, DstIn, DstIn>
where
    SrcIn: DeserializeOwned + 'static,
    DstIn: Serialize + 'static,
{
    /// `->` 单值直连（共享作用域）。
    pub fn direct(self) -> Edge {
        self.via(direct())
    }

    /// `->!` 单值隔离调用（进入独立子图作用域）。
    pub fn isolated(self) -> Edge {
        self.via(isolated_direct())
    }
}

impl<SrcIn, DstIn> MappedFailureEdgeBuilder<SrcIn, Vec<DstIn>, DstIn>
where
    SrcIn: DeserializeOwned + 'static,
    DstIn: Serialize + 'static,
{
    /// `->*` 展开列表（共享作用域）。
    pub fn expand(self) -> Edge {
        self.via(shared_expand())
    }

    /// `->+` 展开列表（每项进入独立子图作用域）。
    pub fn expand_isolated(self) -> Edge {
        self.via(isolated_expand())
    }
}
