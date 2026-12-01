//! 统一的流式边构造器：单向流水线（端点 → 可选 `when` → 可选 `map` → 分发箭头）。
//!
//! 成功边的源载荷为 `Src::Out`，失败边的源载荷为 [`Failed<Src::In>`]，两者在构造期完全同构，
//! 共享同一套 [`EdgeBuilder<Src, DstIn>`] 与 [`MappedEdgeBuilder<Src, Payload, DstIn>`]：
//! - 均未附加：走透传快路径（成功边零 serde 透传，失败边免源输入反序列化直接包装）；
//! - 仅附加 `when`：借用 `&Value` 反序列化一次判条件，命中后跳过重序列化直接透传/包装；
//! - 附加 `map`：反序列化一次源载荷，依次执行可选条件、转换与按箭头序列化。

use std::{marker::PhantomData, sync::Arc};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use super::{
    Edge, EdgeError, EdgeMode, Failed,
    planner::{EdgePlanner, pass_through_value, serialize_inputs, wrap_failed_value},
};
use crate::graph::node::{
    EdgeSlot, JoinInput, JoinSlot, Node, NodeError, NodeKey, TypeFingerprint,
};

type CondFn<Src> = Box<dyn Fn(&Src) -> bool + Send + Sync>;
type TransFn<Src, Payload> = Box<dyn Fn(Src) -> Payload + Send + Sync>;
type DecodeSuccess<Src> = fn(&Arc<str>, &Value) -> Result<Src, EdgeError>;
type DecodeFailure<Src> = fn(&Arc<str>, &Value, &NodeError) -> Result<Src, EdgeError>;

/// 决定如何从运行期原始 JSON / 错误解码出边源载荷 `Src`（成功边 `SrcOut` 或失败边 `Failed<SrcIn>`）。
enum EdgeSource<Src> {
    Success(DecodeSuccess<Src>),
    Failure(DecodeFailure<Src>),
}

impl<Src> Copy for EdgeSource<Src> {}
impl<Src> Clone for EdgeSource<Src> {
    fn clone(&self) -> Self {
        *self
    }
}

fn decode_success<SrcOut: DeserializeOwned>(
    src: &Arc<str>,
    out: &Value,
) -> Result<SrcOut, EdgeError> {
    SrcOut::deserialize(out).map_err(|e| EdgeError::BadSrcOut {
        src: src.clone(),
        detail: e.to_string(),
    })
}

fn decode_failure<SrcIn: DeserializeOwned>(
    src: &Arc<str>,
    input: &Value,
    err: &NodeError,
) -> Result<Failed<SrcIn>, EdgeError> {
    let input = SrcIn::deserialize(input).map_err(|e| EdgeError::BadSrcIn {
        src: src.clone(),
        detail: e.to_string(),
    })?;
    Ok(Failed {
        input,
        error: err.clone(),
    })
}

/// 跨构造阶段共享的端点、类型指纹与解码器元数据。
struct EdgeMeta<Src> {
    src: Arc<str>,
    dst: Arc<str>,
    slot: Option<EdgeSlot>,
    src_type: TypeFingerprint,
    dst_type: TypeFingerprint,
    source: EdgeSource<Src>,
}

impl<SrcOut: DeserializeOwned + 'static> EdgeMeta<SrcOut> {
    fn success<Ctx, Input>(src: Arc<str>, target: EdgeTarget<Ctx, Input>) -> Self {
        Self {
            src,
            dst: target.dst,
            slot: target.slot,
            src_type: TypeFingerprint::of::<SrcOut>(),
            dst_type: target.dst_type,
            source: EdgeSource::Success(decode_success::<SrcOut>),
        }
    }
}

impl<SrcIn: DeserializeOwned + 'static> EdgeMeta<Failed<SrcIn>> {
    fn failure<Ctx, Input>(src: Arc<str>, target: EdgeTarget<Ctx, Input>) -> Self {
        Self {
            src,
            dst: target.dst,
            slot: target.slot,
            src_type: TypeFingerprint::of::<SrcIn>(),
            dst_type: target.dst_type,
            source: EdgeSource::Failure(decode_failure::<SrcIn>),
        }
    }
}

impl<Src> EdgeMeta<Src> {
    fn finish(self, mode: EdgeMode, planner: EdgePlanner) -> Edge {
        Edge::new(
            self.src,
            self.dst,
            self.slot,
            mode,
            self.src_type,
            self.dst_type,
            planner,
        )
    }
}

// ============================================================================
// 强类型边端点
// ============================================================================

/// 可复用于多条边的源节点。
#[derive(Clone)]
pub struct EdgeFrom<Src> {
    src: Src,
}

impl Edge {
    /// 从注册节点返回的 [`NodeKey`] 构造成功边或失败边。
    pub fn from<Ctx, Src: Node<Ctx>>(src: &NodeKey<Ctx, Src>) -> EdgeFrom<NodeKey<Ctx, Src>> {
        EdgeFrom { src: src.clone() }
    }
}

impl<Ctx, Src: Node<Ctx>> EdgeFrom<NodeKey<Ctx, Src>> {
    /// 构造指向节点或 JOIN 槽位的成功边，源载荷为 `Src::Out`。
    pub fn success_to<Input: Serialize + 'static>(
        &self,
        target: impl Into<EdgeTarget<Ctx, Input>>,
    ) -> EdgeBuilder<Src::Out, Input> {
        EdgeBuilder::new(EdgeMeta::success(self.src.arc_name(), target.into()))
    }

    /// 构造指向节点或 JOIN 槽位的失败边，源载荷为 [`Failed<Src::In>`]。
    pub fn error_to<Input: Serialize + 'static>(
        &self,
        target: impl Into<EdgeTarget<Ctx, Input>>,
    ) -> EdgeBuilder<Failed<Src::In>, Input> {
        EdgeBuilder::new(EdgeMeta::failure(self.src.arc_name(), target.into()))
    }
}

/// 边的目标参数。普通目标传 `&NodeKey`，JOIN 目标传 `(&NodeKey, JoinSlot)`。
pub struct EdgeTarget<Ctx, Input> {
    dst: Arc<str>,
    slot: Option<EdgeSlot>,
    dst_type: TypeFingerprint,
    marker: PhantomData<fn(Ctx) -> Input>,
}

impl<Ctx, Dst: Node<Ctx>> From<&NodeKey<Ctx, Dst>> for EdgeTarget<Ctx, Dst::In> {
    fn from(dst: &NodeKey<Ctx, Dst>) -> Self {
        Self {
            dst: dst.arc_name(),
            slot: None,
            dst_type: TypeFingerprint::of::<Dst::In>(),
            marker: PhantomData,
        }
    }
}

impl<Ctx, Input> EdgeTarget<Ctx, Input> {
    fn for_slot<Dst: Node<Ctx>, Field: 'static, const OPTIONAL_SET: bool>(
        dst: &NodeKey<Ctx, Dst>,
        slot: JoinSlot<Dst::In, Field, OPTIONAL_SET>,
    ) -> Self {
        Self {
            dst: dst.arc_name(),
            slot: Some(slot.edge_slot()),
            dst_type: TypeFingerprint::of::<Field>(),
            marker: PhantomData,
        }
    }
}

impl<Ctx, Dst: Node<Ctx>, Field: 'static, const OPTIONAL_SET: bool>
    From<(&NodeKey<Ctx, Dst>, JoinSlot<Dst::In, Field, OPTIONAL_SET>)> for EdgeTarget<Ctx, Field>
where
    Dst::In: JoinInput,
{
    fn from((dst, slot): (&NodeKey<Ctx, Dst>, JoinSlot<Dst::In, Field, OPTIONAL_SET>)) -> Self {
        Self::for_slot(dst, slot)
    }
}

impl<Ctx, Dst: Node<Ctx>, Item: 'static>
    From<(&NodeKey<Ctx, Dst>, JoinSlot<Dst::In, Option<Item>, true>)> for EdgeTarget<Ctx, Item>
where
    Dst::In: JoinInput,
{
    fn from((dst, slot): (&NodeKey<Ctx, Dst>, JoinSlot<Dst::In, Option<Item>, true>)) -> Self {
        Self::for_slot(dst, slot)
    }
}

// ============================================================================
// 阶段 1：可选过滤（when）→ 可进入转换（map）或直接分发
// ============================================================================

/// 未附加转换的统一边构造器：可链式附加条件谓词、进入 `.map(...)` 或直接以箭头终结。
pub struct EdgeBuilder<Src, DstIn> {
    meta: EdgeMeta<Src>,
    cond: Option<CondFn<Src>>,
    marker: PhantomData<fn() -> DstIn>,
}

impl<Src, DstIn> EdgeBuilder<Src, DstIn> {
    fn new(meta: EdgeMeta<Src>) -> Self {
        Self {
            meta,
            cond: None,
            marker: PhantomData,
        }
    }
}

impl<Src: 'static, DstIn> EdgeBuilder<Src, DstIn> {
    /// 附加触发条件（成功边接收 `&Src::Out`，失败边接收 `&Failed<Src::In>`）；多次调用按 `&&` 短路组合。
    pub fn when<F>(mut self, cond: F) -> Self
    where
        F: Fn(&Src) -> bool + Send + Sync + 'static,
    {
        self.cond = Some(match self.cond {
            Some(prev) => Box::new(move |src| prev(src) && cond(src)),
            None => Box::new(cond),
        });
        self
    }

    /// 条件命中后，将源载荷按值交给转换函数，再按箭头分发结果。
    pub fn map<Payload: 'static, F>(self, transform: F) -> MappedEdgeBuilder<Src, Payload, DstIn>
    where
        F: Fn(Src) -> Payload + Send + Sync + 'static,
    {
        MappedEdgeBuilder {
            meta: self.meta,
            cond: self.cond,
            transform: Box::new(transform),
            marker: PhantomData,
        }
    }
}

impl<Src: 'static, DstIn: Serialize + 'static> EdgeBuilder<Src, DstIn> {
    /// 以指定分发箭头完成构边：无条件走透传快路径，有条件则反序列化判条件后免重序列化透传。
    fn finish(self, mode: EdgeMode) -> Edge {
        let src = self.meta.src.clone();
        let is_expand = mode.is_expand();
        let planner = match (self.meta.source, self.cond) {
            (EdgeSource::Success(_), None) => EdgePlanner::success_pass_through(),
            (EdgeSource::Failure(_), None) => EdgePlanner::failure_pass_through(),
            (EdgeSource::Success(decode), Some(cond)) => EdgePlanner::success(move |out| {
                let typed = decode(&src, out)?;
                if !cond(&typed) {
                    return Ok(Vec::new());
                }
                pass_through_value(&src, out, is_expand)
            }),
            (EdgeSource::Failure(decode), Some(cond)) => EdgePlanner::failure(move |input, err| {
                let failed = decode(&src, input, err)?;
                if !cond(&failed) {
                    return Ok(Vec::new());
                }
                wrap_failed_value(&src, input, err).map(|v| vec![v])
            }),
        };
        self.meta.finish(mode, planner)
    }
}

impl<DstIn: Serialize + 'static> EdgeBuilder<DstIn, DstIn> {
    /// `->` 单值直连（共享作用域）。
    pub fn direct(self) -> Edge {
        self.finish(EdgeMode::Direct)
    }

    /// `->!` 单值隔离调用（进入独立子图作用域）。
    pub fn isolated(self) -> Edge {
        self.finish(EdgeMode::IsolatedDirect)
    }
}

impl<DstIn: Serialize + 'static> EdgeBuilder<Vec<DstIn>, DstIn> {
    /// `->*` 展开列表（共享作用域）。
    pub fn expand(self) -> Edge {
        self.finish(EdgeMode::SharedExpand)
    }

    /// `->+` 展开列表（每项进入独立子图作用域）。
    pub fn expand_isolated(self) -> Edge {
        self.finish(EdgeMode::IsolatedExpand)
    }
}

// ============================================================================
// 阶段 2：已附加转换，仅允许以分发箭头终结（保证先过滤再转换的单向顺序）
// ============================================================================

/// 已附加 `.map(...)` 的统一边构造器，只接受分发箭头完成构边。
pub struct MappedEdgeBuilder<Src, Payload, DstIn> {
    meta: EdgeMeta<Src>,
    cond: Option<CondFn<Src>>,
    transform: TransFn<Src, Payload>,
    marker: PhantomData<fn() -> DstIn>,
}

impl<Src: 'static, Payload: 'static, DstIn: Serialize + 'static>
    MappedEdgeBuilder<Src, Payload, DstIn>
{
    /// 以指定分发箭头完成构边：仅反序列化一次源载荷，依次执行可选条件、转换与序列化。
    fn finish<Inputs>(self, mode: EdgeMode, inputs: fn(Payload) -> Inputs) -> Edge
    where
        Inputs: IntoIterator<Item = DstIn> + 'static,
    {
        let src = self.meta.src.clone();
        let plan = move |src: &Arc<str>, typed: Src| {
            if self.cond.as_ref().is_some_and(|cond| !cond(&typed)) {
                return Ok(Vec::new());
            }
            serialize_inputs(src, inputs((self.transform)(typed)))
        };
        let planner = match self.meta.source {
            EdgeSource::Success(decode) => {
                EdgePlanner::success(move |out| plan(&src, decode(&src, out)?))
            }
            EdgeSource::Failure(decode) => {
                EdgePlanner::failure(move |input, err| plan(&src, decode(&src, input, err)?))
            }
        };
        self.meta.finish(mode, planner)
    }
}

impl<Src: 'static, DstIn: Serialize + 'static> MappedEdgeBuilder<Src, DstIn, DstIn> {
    /// `->` 单值直连（共享作用域）。
    pub fn direct(self) -> Edge {
        self.finish(EdgeMode::Direct, std::iter::once)
    }

    /// `->!` 单值隔离调用（进入独立子图作用域）。
    pub fn isolated(self) -> Edge {
        self.finish(EdgeMode::IsolatedDirect, std::iter::once)
    }
}

impl<Src: 'static, DstIn: Serialize + 'static> MappedEdgeBuilder<Src, Vec<DstIn>, DstIn> {
    /// `->*` 展开列表（共享作用域）。
    pub fn expand(self) -> Edge {
        self.finish(EdgeMode::SharedExpand, std::convert::identity)
    }

    /// `->+` 展开列表（每项进入独立子图作用域）。
    pub fn expand_isolated(self) -> Edge {
        self.finish(EdgeMode::IsolatedExpand, std::convert::identity)
    }
}
