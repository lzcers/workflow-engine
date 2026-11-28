//! 擦除后的边规划器与零拷贝热路径辅助。

use std::sync::Arc;

use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use super::{EdgeError, EdgeKind};
use crate::node::NodeError;

type SuccessPlannerFn = Box<dyn Fn(&Value) -> Result<Vec<Value>, EdgeError> + Send + Sync>;
type FailurePlannerFn =
    Box<dyn Fn(&Value, &NodeError) -> Result<Vec<Value>, EdgeError> + Send + Sync>;

/// 擦除后的边规划器，统一承载透传、条件过滤与载荷转换。
pub(super) struct EdgePlanner(Planner);

enum Planner {
    /// 无条件且无转换：直接透传原值或解包 JSON 数组，零 serde 往返。
    PassThrough(EdgeKind),
    Success(SuccessPlannerFn),
    Failure(FailurePlannerFn),
}

impl EdgePlanner {
    pub(super) fn pass_through(kind: EdgeKind) -> Self {
        Self(Planner::PassThrough(kind))
    }

    pub(super) fn success(
        f: impl Fn(&Value) -> Result<Vec<Value>, EdgeError> + Send + Sync + 'static,
    ) -> Self {
        Self(Planner::Success(Box::new(f)))
    }

    pub(super) fn failure(
        f: impl Fn(&Value, &NodeError) -> Result<Vec<Value>, EdgeError> + Send + Sync + 'static,
    ) -> Self {
        Self(Planner::Failure(Box::new(f)))
    }

    pub(super) fn kind(&self) -> EdgeKind {
        match &self.0 {
            Planner::PassThrough(kind) => *kind,
            Planner::Success(_) => EdgeKind::Success,
            Planner::Failure(_) => EdgeKind::Failure,
        }
    }

    pub(super) fn plan_success(
        &self,
        src: &Arc<str>,
        is_expand: bool,
        out: &Value,
    ) -> Result<Vec<Value>, EdgeError> {
        match &self.0 {
            Planner::PassThrough(EdgeKind::Success) => {
                pass_through_value(src, out, is_expand, EdgeKind::Success)
            }
            Planner::Success(f) => f(out),
            Planner::PassThrough(EdgeKind::Failure) | Planner::Failure(_) => Ok(Vec::new()),
        }
    }

    pub(super) fn plan_failure(
        &self,
        src: &Arc<str>,
        is_expand: bool,
        input: &Value,
        err: &NodeError,
    ) -> Result<Vec<Value>, EdgeError> {
        match &self.0 {
            Planner::PassThrough(EdgeKind::Failure) => {
                pass_through_value(src, input, is_expand, EdgeKind::Failure)
            }
            Planner::Failure(f) => f(input, err),
            Planner::PassThrough(EdgeKind::Success) | Planner::Success(_) => Ok(Vec::new()),
        }
    }
}

pub(super) fn deserialize_src<Src: DeserializeOwned>(
    src: &Arc<str>,
    value: &Value,
    kind: EdgeKind,
) -> Result<Src, EdgeError> {
    Src::deserialize(value).map_err(|e| match kind {
        EdgeKind::Success => EdgeError::BadSrcOut {
            src: src.clone(),
            detail: e.to_string(),
        },
        EdgeKind::Failure => EdgeError::BadSrcIn {
            src: src.clone(),
            detail: e.to_string(),
        },
    })
}

pub(super) fn pass_through_value(
    src: &Arc<str>,
    value: &Value,
    is_expand: bool,
    kind: EdgeKind,
) -> Result<Vec<Value>, EdgeError> {
    if !is_expand {
        return Ok(vec![value.clone()]);
    }
    match value {
        Value::Array(items) => Ok(items.clone()),
        _ => Err(match kind {
            EdgeKind::Success => EdgeError::BadSrcOut {
                src: src.clone(),
                detail: "expected JSON array for expand arrow".into(),
            },
            EdgeKind::Failure => EdgeError::BadSrcIn {
                src: src.clone(),
                detail: "expected JSON array for expand arrow".into(),
            },
        }),
    }
}

pub(super) fn serialize_inputs<DstIn: Serialize>(
    src: &Arc<str>,
    inputs: impl IntoIterator<Item = DstIn>,
) -> Result<Vec<Value>, EdgeError> {
    inputs
        .into_iter()
        .map(|input| {
            serde_json::to_value(input).map_err(|e| EdgeError::BadDstIn {
                src: src.clone(),
                detail: e.to_string(),
            })
        })
        .collect()
}
