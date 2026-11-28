//! 成功边流式构造器：单向流水线（端点 → 可选 `when` → 可选 `map` → 分发箭头）。
//!
//! 构造期按是否附加 `when` / `map` 选择最优热路径：
//! - 均未附加：[`EdgePlanner::pass_through`]，零 serde 往返、零额外装箱；
//! - 仅附加 `when`：借用 `&Value` 反序列化一次判条件，命中后直接透传原 `&Value`（跳过重序列化）；
//! - 附加 `map`：反序列化一次 `SrcOut`，先判可选条件，命中后转换并按箭头序列化。

use std::{marker::PhantomData, sync::Arc};

use serde::{Serialize, de::DeserializeOwned};

use super::{
    Edge, EdgeKind, EdgeMeta,
    arrow::{Arrow, direct, isolated_direct, isolated_expand, shared_expand},
    planner::{EdgePlanner, deserialize_src, pass_through_value, serialize_inputs},
};
use crate::node::{JoinInput, JoinSlot, Node, NodeKey};

type SuccessCond<SrcOut> = Box<dyn Fn(&SrcOut) -> bool + Send + Sync>;
type SuccessTrans<SrcOut, Payload> = Box<dyn Fn(&SrcOut) -> Payload + Send + Sync>;

// ============================================================================
// 源端点构造器（强类型 NodeKey / 动态节点名）
// ============================================================================

/// 从强类型 [`NodeKey`] 出发的成功边起点，编译期校验 `Src::Out` 与目标输入类型接线。
pub struct CheckedSuccessFrom<Ctx, Src: Node<Ctx>> {
    src: Arc<str>,
    marker: PhantomData<fn(Ctx) -> Src>,
}

impl<Ctx, Src: Node<Ctx>> CheckedSuccessFrom<Ctx, Src> {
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
    ) -> SuccessEdgeBuilder<Src::Out, Dst::In> {
        SuccessEdgeBuilder::new(EdgeMeta::new(self.src, dst.arc_name(), None))
    }

    /// 指向强类型 JOIN 节点的指定槽位。
    #[allow(clippy::wrong_self_convention)]
    pub fn to_slot<Dst, SlotItem>(
        self,
        dst: &NodeKey<Ctx, Dst>,
        slot: JoinSlot<Dst::In, SlotItem>,
    ) -> SuccessEdgeBuilder<Src::Out, SlotItem>
    where
        Dst: Node<Ctx>,
        Dst::In: JoinInput,
        SlotItem: Serialize + 'static,
    {
        SuccessEdgeBuilder::new(EdgeMeta::new(
            self.src,
            dst.arc_name(),
            Some(slot.edge_slot()),
        ))
    }
}

/// 从动态/静态节点名出发的成功边起点，建图期通过类型指纹校验端口兼容。
pub struct SuccessFrom<SrcOut> {
    src: Arc<str>,
    marker: PhantomData<fn() -> SrcOut>,
}

impl<SrcOut: DeserializeOwned + 'static> SuccessFrom<SrcOut> {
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
    ) -> SuccessEdgeBuilder<SrcOut, DstIn> {
        SuccessEdgeBuilder::new(EdgeMeta::new(self.src, dst.into(), None))
    }

    /// 指向 JOIN 节点名的指定槽位。
    #[allow(clippy::wrong_self_convention)]
    pub fn to_slot<JoinIn, SlotItem: Serialize + 'static>(
        self,
        dst: impl Into<Arc<str>>,
        slot: JoinSlot<JoinIn, SlotItem>,
    ) -> SuccessEdgeBuilder<SrcOut, SlotItem> {
        SuccessEdgeBuilder::new(EdgeMeta::new(self.src, dst.into(), Some(slot.edge_slot())))
    }
}

// ============================================================================
// 阶段 1：可选过滤（when）→ 可进入转换（map）或直接分发（via / direct / expand）
// ============================================================================

/// 未附加转换的成功边构造器，可链式附加条件谓词、进入 `.map(...)` 或直接以箭头终结。
pub struct SuccessEdgeBuilder<SrcOut, DstIn> {
    meta: EdgeMeta,
    cond: Option<SuccessCond<SrcOut>>,
    marker: PhantomData<fn() -> DstIn>,
}

impl<SrcOut, DstIn> SuccessEdgeBuilder<SrcOut, DstIn> {
    fn new(meta: EdgeMeta) -> Self {
        Self {
            meta,
            cond: None,
            marker: PhantomData,
        }
    }
}

impl<SrcOut: 'static, DstIn> SuccessEdgeBuilder<SrcOut, DstIn> {
    /// 附加成功触发条件（接收 `&SrcOut`）；多次调用按 `&&` 顺序短路组合。
    pub fn when<F>(mut self, cond: F) -> Self
    where
        F: Fn(&SrcOut) -> bool + Send + Sync + 'static,
    {
        self.cond = Some(match self.cond {
            Some(prev) => Box::new(move |out| prev(out) && cond(out)),
            None => Box::new(cond),
        });
        self
    }

    /// 附加载荷转换函数，在条件命中后对整份成功输出调用一次，并进入仅可分发的终结阶段。
    pub fn map<Payload, F>(self, transform: F) -> MappedSuccessEdgeBuilder<SrcOut, Payload, DstIn>
    where
        F: Fn(&SrcOut) -> Payload + Send + Sync + 'static,
        Payload: 'static,
    {
        MappedSuccessEdgeBuilder {
            meta: self.meta,
            cond: self.cond,
            transform: Box::new(transform),
            marker: PhantomData,
        }
    }
}

impl<SrcOut, DstIn> SuccessEdgeBuilder<SrcOut, DstIn>
where
    SrcOut: DeserializeOwned + 'static,
    DstIn: Serialize + 'static,
{
    /// 以指定分发箭头完成构边：无条件走零 serde 透传，有条件则反序列化判条件后透传原值。
    pub fn via(self, arrow: Arrow<SrcOut, DstIn>) -> Edge {
        let mode = arrow.mode;
        let planner = match self.cond {
            None => EdgePlanner::pass_through(EdgeKind::Success),
            Some(cond) => {
                let src = self.meta.src.clone();
                let is_expand = mode.is_expand();
                EdgePlanner::success(move |out| {
                    let typed = deserialize_src::<SrcOut>(&src, out, EdgeKind::Success)?;
                    if !cond(&typed) {
                        return Ok(Vec::new());
                    }
                    pass_through_value(&src, out, is_expand, EdgeKind::Success)
                })
            }
        };
        self.meta.finish::<SrcOut, DstIn>(mode, planner)
    }
}

impl<DstIn> SuccessEdgeBuilder<DstIn, DstIn>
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

impl<DstIn> SuccessEdgeBuilder<Vec<DstIn>, DstIn>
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

/// 已附加 `.map(...)` 的成功边构造器，只接受分发箭头完成构边。
pub struct MappedSuccessEdgeBuilder<SrcOut, Payload, DstIn> {
    meta: EdgeMeta,
    cond: Option<SuccessCond<SrcOut>>,
    transform: SuccessTrans<SrcOut, Payload>,
    marker: PhantomData<fn() -> DstIn>,
}

impl<SrcOut, Payload, DstIn> MappedSuccessEdgeBuilder<SrcOut, Payload, DstIn>
where
    SrcOut: DeserializeOwned + 'static,
    Payload: 'static,
    DstIn: Serialize + 'static,
{
    /// 以指定分发箭头完成构边：仅反序列化一次 `SrcOut`，依次执行可选条件、转换与序列化。
    pub fn via(self, arrow: Arrow<Payload, DstIn>) -> Edge {
        let mode = arrow.mode;
        let src = self.meta.src.clone();
        let cond = self.cond;
        let transform = self.transform;
        let planner = EdgePlanner::success(move |out| {
            let typed = deserialize_src::<SrcOut>(&src, out, EdgeKind::Success)?;
            if let Some(cond) = &cond
                && !cond(&typed)
            {
                return Ok(Vec::new());
            }
            serialize_inputs(&src, (arrow.inputs)(transform(&typed)))
        });
        self.meta.finish::<SrcOut, DstIn>(mode, planner)
    }
}

impl<SrcOut, DstIn> MappedSuccessEdgeBuilder<SrcOut, DstIn, DstIn>
where
    SrcOut: DeserializeOwned + 'static,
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

impl<SrcOut, DstIn> MappedSuccessEdgeBuilder<SrcOut, Vec<DstIn>, DstIn>
where
    SrcOut: DeserializeOwned + 'static,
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
