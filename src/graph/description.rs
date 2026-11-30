//! 执行图的只读描述，不包含上下文、运行状态或节点载荷。

use serde::{Deserialize, Serialize};

use super::{
    Edge, EdgeKind, EdgeMode, Graph, GraphError, JoinPolicy, Trigger, validate::validate_subgraphs,
};

/// 已构建执行图的可序列化拓扑。节点按 ID 排序，边按成功/失败及各自注册顺序输出。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GraphDescription {
    pub workflow_id: String,
    pub title: String,
    pub nodes: Vec<NodeDescription>,
    pub edges: Vec<EdgeDescription>,
    pub subgraphs: Vec<SubgraphDescription>,
}

/// 节点信息。输入输出字段为 Rust 类型名，不是 JSON Schema。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeDescription {
    /// 图中注册的节点名，与任务的 name 对应。
    pub id: String,
    pub title: String,
    pub description: String,
    /// JOIN 的失败策略；普通节点为 None，在 JSON 中为 null。
    pub join_policy: Option<JoinPolicy>,
    pub subgraph_id: Option<String>,
    /// 外部触发声明（与入边正交）；无触发器时为 None。
    pub trigger: Option<Trigger>,
    pub input_type: String,
    pub output_type: String,
}

/// 静态子图定义；ID 为完整点路径。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubgraphDescription {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    pub parent_id: Option<String>,
}

/// 一条实际注册的边。相同端点的多条边仍保留为独立记录。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EdgeDescription {
    /// 当前图内唯一的编号，如 success:0；按源码/注册顺序分配。
    pub id: String,
    pub source: String,
    pub target: String,
    /// 目标为 JOIN 节点时的字段槽位名；普通目标为 None。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
    pub kind: EdgeKind,
    /// 箭头的分发方式，对应 `->`、`->!`、`->*` 或 `->+`。
    pub mode: EdgeMode,
}

impl<Ctx> Graph<Ctx> {
    /// 描述实际执行图；不执行节点、条件或转换闭包，不读取或序列化上下文。
    pub fn describe(&self) -> GraphDescription {
        let mut nodes: Vec<_> = self
            .nodes
            .iter()
            .map(|(id, entry)| NodeDescription {
                id: id.to_string(),
                title: entry.title.clone(),
                description: entry.description.clone(),
                join_policy: entry.slots.as_ref().map(|_| entry.join_policy),
                trigger: entry.node.trigger(),
                subgraph_id: entry.scope_path.last().map(|id| id.to_string()),
                input_type: entry.node.in_type().name().to_owned(),
                output_type: entry.node.out_type().name().to_owned(),
            })
            .collect();
        nodes.sort_by(|left, right| left.id.cmp(&right.id));

        let edges = self
            .success_edges
            .iter()
            .enumerate()
            .map(|(index, edge)| describe_edge(index, edge))
            .chain(
                self.failure_edges
                    .iter()
                    .enumerate()
                    .map(|(index, edge)| describe_edge(index, edge)),
            )
            .collect();

        let mut subgraphs = self.subgraphs.clone();
        subgraphs.sort_by(|a, b| a.id.cmp(&b.id));
        GraphDescription {
            workflow_id: self.workflow_id.clone(),
            title: self.title.clone(),
            nodes,
            edges,
            subgraphs,
        }
    }
}

fn describe_edge(index: usize, edge: &Edge) -> EdgeDescription {
    let kind = edge.kind();
    let prefix = match kind {
        EdgeKind::Success => "success",
        EdgeKind::Failure => "failure",
    };
    EdgeDescription {
        id: format!("{prefix}:{index}"),
        source: edge.src().to_owned(),
        target: edge.dst().to_owned(),
        slot: edge.slot_key().map(str::to_owned),
        kind,
        mode: edge.mode(),
    }
}

impl GraphDescription {
    /// 校验静态归属以及隔离边（`->!` / `->+`）的子图边界。
    pub fn validate_subgraphs(&self) -> Result<(), GraphError> {
        let nodes = self.nodes.iter().map(|node| {
            (
                node.id.as_str(),
                node.subgraph_id.as_deref(),
                node.join_policy.is_some(),
            )
        });
        let edges = self
            .edges
            .iter()
            .map(|edge| (edge.source.as_str(), edge.target.as_str(), edge.mode));
        validate_subgraphs(nodes, self.subgraphs.iter(), edges)
    }
}
