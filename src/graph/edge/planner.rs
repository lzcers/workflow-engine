//! 擦除后的边规划器与零拷贝热路径辅助。

use std::sync::Arc;

use serde::Serialize;
use serde_json::Value;

use super::{EdgeError, EdgeKind};
use crate::graph::NodeError;

type SuccessPlannerFn = Box<dyn Fn(&Value) -> Result<Vec<Value>, EdgeError> + Send + Sync>;
type FailurePlannerFn =
    Box<dyn Fn(&Value, &NodeError) -> Result<Vec<Value>, EdgeError> + Send + Sync>;

/// 擦除后的边规划器，统一承载透传、条件过滤与载荷转换。
pub(super) struct EdgePlanner(Planner);

enum Planner {
    /// 成功边：`None` 走零 serde 透传，`Some(f)` 执行条件/转换规划。
    Success(Option<SuccessPlannerFn>),
    /// 失败边：`None` 直接包装 `Failed` JSON，`Some(f)` 执行条件/转换规划。
    Failure(Option<FailurePlannerFn>),
}

impl EdgePlanner {
    pub(super) fn success_pass_through() -> Self {
        Self(Planner::Success(None))
    }

    pub(super) fn failure_pass_through() -> Self {
        Self(Planner::Failure(None))
    }

    pub(super) fn success(
        f: impl Fn(&Value) -> Result<Vec<Value>, EdgeError> + Send + Sync + 'static,
    ) -> Self {
        Self(Planner::Success(Some(Box::new(f))))
    }

    pub(super) fn failure(
        f: impl Fn(&Value, &NodeError) -> Result<Vec<Value>, EdgeError> + Send + Sync + 'static,
    ) -> Self {
        Self(Planner::Failure(Some(Box::new(f))))
    }

    pub(super) fn kind(&self) -> EdgeKind {
        match &self.0 {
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
            Planner::Success(None) => pass_through_value(src, out, is_expand),
            Planner::Success(Some(f)) => f(out),
            Planner::Failure(_) => Ok(Vec::new()),
        }
    }

    pub(super) fn plan_failure(
        &self,
        src: &Arc<str>,
        input: &Value,
        err: &NodeError,
    ) -> Result<Vec<Value>, EdgeError> {
        match &self.0 {
            Planner::Failure(None) => wrap_failed_value(src, input, err).map(|v| vec![v]),
            Planner::Failure(Some(f)) => f(input, err),
            Planner::Success(_) => Ok(Vec::new()),
        }
    }
}

/// 直接组装 [`super::Failed`] 对应的 JSON 对象，无需先反序列化源输入再重序列化。
pub(super) fn wrap_failed_value(
    src: &Arc<str>,
    input: &Value,
    err: &NodeError,
) -> Result<Value, EdgeError> {
    let error = serde_json::to_value(err).map_err(|e| EdgeError::BadDstIn {
        src: src.clone(),
        detail: e.to_string(),
    })?;
    Ok(serde_json::json!({
        "input": input,
        "error": error,
    }))
}

pub(super) fn pass_through_value(
    src: &Arc<str>,
    value: &Value,
    is_expand: bool,
) -> Result<Vec<Value>, EdgeError> {
    if !is_expand {
        return Ok(vec![value.clone()]);
    }
    match value {
        Value::Array(items) => Ok(items.clone()),
        _ => Err(EdgeError::BadSrcOut {
            src: src.clone(),
            detail: "expected JSON array for expand arrow".into(),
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
