use serde::{Deserialize, Serialize};
use workflow_engine::{
    Edge, Graph, GraphError, JoinInput, JoinNode, Node, NodeError, Trigger,
    graph::{EdgeMode, MergeMode, NodeKind},
    task::Dispatch,
    workflow,
};

struct Ctx;

struct PassThrough;
impl Node<Ctx> for PassThrough {
    type In = serde_json::Value;
    type Out = serde_json::Value;

    async fn execute(&self, _ctx: &mut Ctx, input: Self::In) -> Result<Self::Out, NodeError> {
        Ok(input)
    }
}

struct Values;
impl Node<Ctx> for Values {
    type In = Vec<serde_json::Value>;
    type Out = Vec<serde_json::Value>;

    async fn execute(&self, _: &mut Ctx, input: Self::In) -> Result<Self::Out, NodeError> {
        Ok(input)
    }
}

#[test]
fn arrows_route_collections_as_one_input_or_as_individual_items() {
    use serde_json::json;
    let graph = workflow! {
        workflow_id: "collection-routes";
        title: "Collection routes";
        context: Ctx;
        nodes { source => Values, batch => Values }
        subgraph analysis { nodes { item => PassThrough, batch_in => Values } }
        edges {
            source -> batch,
            source ->! analysis.batch_in,
            source ->* analysis.item,
            source ->+ analysis.item,
            source ->+ analysis.item when(|items| items.len() > 1) |>
                |items| items.into_iter().rev().collect(),
            source ->* analysis.item on_error |> |e| e.input,
            source ->+ analysis.item when_error(|e| e.error.is_retryable()) |>
                |e| e.input.into_iter().rev().collect(),
        }
    }
    .unwrap();

    let description = graph.describe();
    let modes: Vec<_> = description.edges.iter().map(|edge| edge.mode).collect();
    assert_eq!(
        modes,
        [
            EdgeMode::Direct,
            EdgeMode::IsolatedDirect,
            EdgeMode::SharedExpand,
            EdgeMode::IsolatedExpand,
            EdgeMode::IsolatedExpand,
            EdgeMode::SharedExpand,
            EdgeMode::IsolatedExpand,
        ]
    );
    assert_eq!(
        serde_json::to_value(modes).unwrap(),
        json!([
            "direct",
            "isolated_direct",
            "shared_expand",
            "isolated_expand",
            "isolated_expand",
            "shared_expand",
            "isolated_expand"
        ])
    );
    let plans = graph.plan_success("source", &json!([1, 2])).unwrap();
    assert_eq!(plans.len(), 5);
    assert_eq!(plans[0].inputs, [json!([1, 2])]);
    assert_eq!(plans[0].dst.as_ref(), "batch");
    assert_eq!(plans[1].dst.as_ref(), "analysis.batch_in");
    assert_eq!(plans[1].dispatch, Dispatch::PerInputScope);
    assert_eq!(plans[1].inputs, [json!([1, 2])]);
    for plan in &plans[2..] {
        assert_eq!(plan.dst.as_ref(), "analysis.item");
    }
    assert_eq!(plans[2].dispatch, Dispatch::Shared);
    assert_eq!(plans[2].inputs, [json!(1), json!(2)]);
    assert_eq!(plans[3].dispatch, Dispatch::PerInputScope);
    assert_eq!(plans[3].inputs, plans[2].inputs);
    assert_eq!(plans[4].dispatch, Dispatch::PerInputScope);
    assert_eq!(plans[4].inputs, [json!(2), json!(1)]);

    let empty = graph.plan_success("source", &json!([])).unwrap();
    assert_eq!(empty.len(), 2);
    assert_eq!(empty[0].inputs, [json!([])]);
    assert_eq!(empty[1].inputs, [json!([])]);
    let singleton = graph.plan_success("source", &json!([1])).unwrap();
    assert_eq!(singleton.len(), 4);

    let retry = graph
        .plan_failure("source", &json!([1, 2]), &NodeError::retryable("retry"))
        .unwrap();
    assert_eq!(retry.len(), 2);
    assert_eq!(retry[0].dispatch, Dispatch::Shared);
    assert_eq!(retry[0].inputs, [json!(1), json!(2)]);
    assert_eq!(retry[1].dispatch, Dispatch::PerInputScope);
    assert_eq!(retry[1].inputs, [json!(2), json!(1)]);
    let permanent = graph
        .plan_failure("source", &json!([1, 2]), &NodeError::permanent("stop"))
        .unwrap();
    assert_eq!(permanent.len(), 1);
    assert_eq!(permanent[0].dispatch, Dispatch::Shared);
}

#[derive(Serialize, Deserialize, JoinInput)]
struct SingleValueJoin {
    #[join(collect)]
    items: Vec<serde_json::Value>,
}

#[test]
fn isolated_arrows_reject_join_targets() {
    let graph = workflow! {
        workflow_id: "isolated-join";
        title: "Isolated JOIN";
        context: Ctx;
        nodes { source => Values }
        subgraph analysis { nodes { join => JoinNode::<SingleValueJoin>::new() } }
        edges { source ->+ analysis.join::items }
    };
    assert!(matches!(graph, Err(GraphError::InvalidEdge { .. })));
}

struct TriggeredNode(Option<Trigger>);

impl Node<Ctx> for TriggeredNode {
    type In = serde_json::Value;
    type Out = serde_json::Value;

    fn trigger(&self) -> Option<Trigger> {
        self.0.clone()
    }

    async fn execute(&self, _: &mut Ctx, input: Self::In) -> Result<Self::Out, NodeError> {
        Ok(input)
    }
}

fn cron_trigger() -> Trigger {
    Trigger {
        kind: "cron".into(),
        config: serde_json::json!({"expression": "0 9 * * *", "timezone": "Asia/Shanghai"}),
    }
}

#[test]
fn triggers_are_discovered_and_orthogonal_to_incoming_edges() {
    let graph = workflow! {
        workflow_id: "event-description";
        title: "Event description";
        context: Ctx;
        nodes {
            z_tick => TriggeredNode(Some(cron_trigger())),
            process => PassThrough,
            #[title = "支付回调"]
            a_payment => TriggeredNode(Some(Trigger {
                kind: "payment.webhook".into(),
                config: serde_json::json!({"path": "/payments"}),
            })),
        }
        edges {
            z_tick -> process,
            a_payment -> process,
            // 外部触发元数据与上游入边完全正交：允许上游继续触发带 trigger 的节点。
            process -> a_payment on_error |> |e| e.input,
        }
    }
    .unwrap();

    let triggers = graph.triggers();
    assert_eq!(
        triggers.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        ["a_payment", "z_tick"]
    );
    assert_eq!(triggers[0].1.kind, "payment.webhook");
    assert_eq!(triggers[1].1, cron_trigger());

    let description = graph.describe();
    assert_eq!(description.nodes[0].id, "a_payment");
    assert_eq!(description.nodes[0].title, "支付回调");
    assert_eq!(description.nodes[0].kind, NodeKind::Normal);
    assert_eq!(description.nodes[0].trigger.as_ref(), Some(&triggers[0].1));
    assert_eq!(description.nodes[1].id, "process");
    assert!(description.nodes[1].trigger.is_none());
}

#[test]
fn success_cycles_and_failure_self_loops_are_rejected() {
    let cycle = workflow! {
        workflow_id: "cycle"; title: "Cycle"; context: Ctx;
        nodes { a => PassThrough, b => PassThrough }
        edges { a -> b, a -> b, b -> a }
    };
    assert!(matches!(cycle, Err(GraphError::SuccessCycle)));

    let self_loop = workflow! {
        workflow_id: "self-loop"; title: "Self-loop"; context: Ctx;
        nodes { a => PassThrough }
        edges { a -> a }
    };
    assert!(matches!(self_loop, Err(GraphError::SuccessCycle)));

    let failure_loop = workflow! {
        workflow_id: "failure-self-loop"; title: "Failure self-loop"; context: Ctx;
        nodes { a => PassThrough }
        edges { a -> a on_error |> |e| e.input }
    };
    assert!(matches!(
        failure_loop,
        Err(GraphError::FailureSelfLoop { src, dst }) if src == "a" && dst == "a"
    ));
}

#[test]
fn failure_edge_dsl_syntax_and_source_order() {
    let g: Graph<Ctx> = workflow!(
        workflow_id: "test";
        title: "测试工作流";
        context: Ctx;
        nodes {
            #[title = "源节点"]
            a => PassThrough,
            #[description = "失败后分流"]
            b => PassThrough,
            c => PassThrough,
        }
        edges {
            a -> b |> |_: serde_json::Value| serde_json::json!(1),
            b -> c when_error(|e| e.error.is_retryable()) |> |e| e.input,
            b -> a on_error |> |_| serde_json::json!(2),
        }
    )
    .unwrap();

    let description = g.describe();
    assert_eq!(description.nodes[0].title, "源节点");
    assert_eq!(description.nodes[0].description, "");
    assert_eq!(description.nodes[1].title, "b");
    assert_eq!(description.nodes[1].description, "失败后分流");
    assert_eq!(description.nodes[2].title, "c");
    assert_eq!(description.nodes[2].description, "");

    let retry = g
        .plan_failure("b", &serde_json::json!(1), &NodeError::retryable("boom"))
        .unwrap();
    let dsts: Vec<_> = retry.iter().map(|s| s.dst.as_ref()).collect();
    assert_eq!(dsts, ["c", "a"]);
    let skip = g
        .plan_failure("b", &serde_json::json!(1), &NodeError::permanent("boom"))
        .unwrap();
    assert_eq!(skip.len(), 1);
    assert_eq!(skip[0].dst.as_ref(), "a");
}

#[tokio::test]
async fn infers_instance_and_context_types_and_evaluates_each_expression_once() {
    struct OffsetContext(i32);
    struct OffsetNode(i32);
    impl Node<OffsetContext> for OffsetNode {
        type In = i32;
        type Out = i32;
        async fn execute(&self, ctx: &mut OffsetContext, input: i32) -> Result<i32, NodeError> {
            Ok(input + self.0 + ctx.0)
        }
    }
    let mut constructions = 0;
    let destination = OffsetNode(4);
    let workflow_id = String::from("offset_workflow");
    let workflow_title = String::from("偏移工作流");
    let title = String::from("带偏移的源节点");
    let description = String::from("节点和上下文共同计算偏移");
    let graph = workflow!(
        workflow_id: { constructions += 1; workflow_id };
        title: { constructions += 1; workflow_title };
        context: { constructions += 1; OffsetContext(3) };
        nodes {
            #[title = { constructions += 1; title }]
            #[description = { constructions += 1; description }]
            source => { constructions += 1; OffsetNode(2) },
            destination => destination,
        }
        edges {
            source -> destination when(|output| *output > 0) |> |output| output + 1,
            destination -> source when_error(|e| e.input > 0 && e.error.is_retryable()) |>
                |e| e.input,
        }
    )
    .unwrap();
    assert_eq!(constructions, 6);
    assert_eq!(graph.workflow_id(), "offset_workflow");
    assert_eq!(graph.title(), "偏移工作流");
    assert_eq!(graph.context().0, 3);
    let source = graph
        .describe()
        .nodes
        .into_iter()
        .find(|node| node.id == "source")
        .unwrap();
    assert_eq!(source.title, "带偏移的源节点");
    assert_eq!(source.description, "节点和上下文共同计算偏移");
    let mut context = OffsetContext(graph.context().0);
    let output = graph
        .execute("source", &mut context, serde_json::json!(5))
        .await
        .unwrap();
    assert_eq!(output, serde_json::json!(10));
    let successors = graph.plan_success("source", &output).unwrap();
    assert_eq!(successors[0].inputs, vec![serde_json::json!(11)]);
    let failure = graph
        .plan_failure("destination", &output, &NodeError::retryable("retry"))
        .unwrap();
    assert_eq!(failure[0].inputs, vec![output]);
}

#[derive(Serialize, Deserialize, JoinInput)]
struct NestedJoin {
    signal: serde_json::Value,
    fetch: serde_json::Value,
    optional_extra: Option<serde_json::Value>,
}

#[test]
fn join_requires_an_incoming_edge_for_each_required_slot() {
    let graph = workflow! {
        workflow_id: "unwired"; title: "Unwired JOIN"; context: Ctx;
        nodes { source => PassThrough, join => JoinNode::<NestedJoin>::new() }
        edges { source -> join::signal }
    };
    assert!(matches!(
        graph,
        Err(GraphError::InvalidJoin { node, detail }) if node == "join" && detail.contains("fetch")
    ));
}

#[test]
fn nested_subgraphs_and_dynamic_conditional_join() {
    let graph = workflow! {
        workflow_id: "nested";
        title: "Nested";
        context: Ctx;
        nodes { source => PassThrough }
        subgraph batch {
            nodes { fetch => PassThrough }
            #[title = "信号分析"]
            #[description = "隔离计算子图"]
            subgraph analysis {
                nodes { signal => PassThrough, join => JoinNode::<NestedJoin>::new() }
                edges { signal -> join::signal }
            }
            edges { fetch -> analysis.signal, fetch -> analysis.join::fetch }
        }
        nodes { output => PassThrough }
        edges {
            source -> batch.fetch,
            batch.analysis.join -> output |> |joined| serde_json::to_value(joined).unwrap(),
        }
    }
    .unwrap();
    let mut description = graph.describe();
    description.validate_subgraphs().unwrap();
    assert_eq!(description.subgraphs.len(), 2);

    let analysis = description
        .subgraphs
        .iter()
        .find(|s| s.id == "batch.analysis")
        .unwrap();
    assert_eq!(analysis.parent_id.as_deref(), Some("batch"));
    assert_eq!(analysis.description, "隔离计算子图");
    description.edges[0].target = "unregistered".into();
    assert_eq!(
        description.validate_subgraphs(),
        Err(GraphError::UnknownNode("unregistered".into()))
    );
    assert_eq!(
        graph.subgraph_path("batch.analysis.signal").unwrap(),
        ["batch", "batch.analysis"]
    );
    let plans = graph
        .plan_success("batch.fetch", &serde_json::json!(1))
        .unwrap();
    assert_eq!(plans.len(), 2);
    assert_eq!(
        graph.subgraph_path(plans[0].dst.as_ref()).unwrap(),
        ["batch", "batch.analysis"]
    );
    let join = &plans[1];
    assert_eq!(
        join.dispatch,
        Dispatch::Join {
            key: "fetch",
            merge: MergeMode::Set
        }
    );
    assert_eq!(join.inputs, [serde_json::json!(1)]);
    assert_eq!(graph.subgraph_path("batch.fetch").unwrap(), ["batch"]);
    assert!(graph.subgraph_path("missing").is_none());

    // 命令式子图与条件边对称校验（多条命令式 when 边可共写同一必填 Set 槽位）
    let builder = Graph::builder("dynamic", "Dynamic", Ctx)
        .subgraph("s1", "Stage 1")
        .subgraph("s1.child", "Child")
        .subgraph("s2", "Stage 2");
    let (builder, s1_a) = builder.node_in_subgraph_with_key("s1.child", "a", PassThrough, "a", "");
    let (builder, s1_b) = builder.node_in_subgraph_with_key("s1", "b", PassThrough, "b", "");
    let (builder, s2_b) = builder.node_in_subgraph_with_key("s2", "b", PassThrough, "b", "");
    let (builder, join) =
        builder.node_key_with("s1.join", JoinNode::<NestedJoin>::new(), "Join", "");
    let dynamic = builder
        .edge(
            Edge::from(&s1_b)
                .success_to((&join, join.slots().signal()))
                .when(|v| v.is_number())
                .direct(),
        )
        .edge(
            Edge::from(&s2_b)
                .success_to((&join, join.slots().signal()))
                .when(|v| v.is_string())
                .direct(),
        )
        .edge(
            Edge::from(&s1_a)
                .success_to((&join, join.slots().fetch()))
                .direct(),
        )
        .build()
        .unwrap();
    assert_eq!(s1_a.name(), "s1.child.a");
    assert_eq!(
        dynamic.subgraph_path(s1_a.name()).unwrap(),
        ["s1", "s1.child"]
    );
    assert_eq!(dynamic.subgraph_path(s1_b.name()).unwrap(), ["s1"]);
    assert_eq!(dynamic.subgraph_path(s2_b.name()).unwrap(), ["s2"]);
    assert!(dynamic.subgraph_path("s1.join").unwrap().is_empty());
    for local_name in ["", "s1.a"] {
        let (invalid, _) = Graph::builder("invalid", "Invalid", Ctx)
            .subgraph("s1", "Stage 1")
            .node_in_subgraph_with_key("s1", local_name, PassThrough, "a", "");
        assert!(matches!(
            invalid.build(),
            Err(GraphError::InvalidQualification { kind: "node", .. })
        ));
    }
    assert!(matches!(
        Graph::builder("orphan", "Orphan", Ctx)
            .subgraph("s1.child", "Child")
            .build(),
        Err(GraphError::UnknownSubgraph(parent)) if parent == "s1"
    ));
}

#[test]
fn subgraph_ids_reject_empty_segments() {
    use workflow_engine::graph::SubgraphDescription;

    let builder = || Graph::builder("paths", "Paths", Ctx).subgraph("batch", "Batch");
    for id in [".leaf", "batch..leaf", "batch."] {
        assert_eq!(
            builder().subgraph(id, "Leaf").build().err(),
            Some(GraphError::InvalidQualification {
                kind: "subgraph",
                id: id.to_owned(),
            })
        );
    }

    let mut description = builder().build().unwrap().describe();
    description.subgraphs.push(SubgraphDescription {
        id: "batch.".into(),
        parent_id: Some("batch".into()),
        title: "Leaf".into(),
        description: String::new(),
    });
    assert_eq!(
        description.validate_subgraphs(),
        Err(GraphError::InvalidQualification {
            kind: "subgraph",
            id: "batch.".into(),
        })
    );
}

#[test]
fn graph_tasks_validate_input_and_resolve_scopes() {
    let graph = workflow! {
        workflow_id: "entries";
        title: "Entries";
        context: Ctx;
        nodes { root => Values }
        subgraph outer {
            subgraph inner { nodes { leaf => Values } }
        }
        edges { root -> outer.inner.leaf }
    }
    .unwrap();
    let leaf = "outer.inner.leaf";
    let input = serde_json::json!([42]);
    assert_eq!(
        graph.task(leaf, input.clone()).unwrap().subgraph_path,
        ["outer", "outer.inner"]
    );
    let root = graph.task("root", input.clone()).unwrap();
    assert!(root.subgraph_path.is_empty());
    assert!(matches!(
        graph.task(leaf, serde_json::json!(42)),
        Err(workflow_engine::EngineError::Input(_))
    ));
    assert!(matches!(
        graph.task("unknown", input),
        Err(workflow_engine::EngineError::UnknownNode(_))
    ));
}

#[test]
fn interleaved_subgraph_declarations_preserve_construction_order() {
    let mut order = Vec::new();
    let graph = workflow! {
        workflow_id: "ordered";
        title: "Ordered";
        context: Ctx;
        nodes { before => { order.push(1); PassThrough } }
        subgraph inner {
            nodes { middle => { order.push(2); PassThrough } }
        }
        nodes { after => { order.push(3); PassThrough } }
        edges { before -> inner.middle, inner.middle -> after }
    }
    .unwrap();
    assert_eq!(order, [1, 2, 3]);
    assert_eq!(graph.describe().nodes.len(), 3);
}

#[test]
fn isolated_arrows_require_an_explicit_subgraph_boundary() {
    let result = workflow! {
        workflow_id: "unbounded";
        title: "Unbounded";
        context: Ctx;
        nodes { source => Values, target => PassThrough }
        edges { source ->+ target }
    };
    assert!(matches!(result, Err(GraphError::InvalidEdge { .. })));
}

#[tokio::test]
async fn join_slots_use_serde_deserialization_names() {
    use serde_json::{Map, Value, json};
    use std::marker::PhantomData;

    struct Tag;

    #[derive(Serialize, Deserialize, JoinInput)]
    #[serde(rename_all(serialize = "SCREAMING_SNAKE_CASE", deserialize = "camelCase"))]
    struct Renamed<T, Marker>
    where
        T: Clone,
    {
        first_value: T,
        #[serde(rename(serialize = "output", deserialize = "input"))]
        second_value: Value,
        r#type: Value,
        #[serde(skip)]
        _marker: PhantomData<Marker>,
    }

    let graph = workflow! {
        workflow_id: "serde-join";
        title: "Renamed slots";
        context: Ctx;
        nodes { source => PassThrough, join => JoinNode::<Renamed<Value, Tag>>::new() }
        edges { source -> join::first_value, source -> join::second_value, source -> join::r#type }
    }
    .unwrap();
    let mut input = Map::new();
    for plan in graph.plan_success("source", &json!(1)).unwrap() {
        let Dispatch::Join { key, .. } = plan.dispatch else {
            panic!("expected a JOIN slot")
        };
        input.insert(key.to_owned(), plan.inputs.into_iter().next().unwrap());
    }
    let input = Value::Object(input);
    assert_eq!(input, json!({"firstValue": 1, "input": 1, "type": 1}));
    let output = graph.execute("join", &mut Ctx, input).await.unwrap();
    assert_eq!(output, json!({"FIRST_VALUE": 1, "output": 1, "TYPE": 1}));
}

#[test]
fn derive_preserves_required_and_optional_set_slots_with_serde_defaults() {
    type MaybeCount = Option<u32>;
    #[derive(Serialize, Deserialize, JoinInput)]
    struct Counts {
        #[join(optional)]
        aliased: MaybeCount,
        #[join(optional)]
        #[serde(default = "default_count")]
        count: u32,
    }
    fn default_count() -> u32 {
        7
    }
    #[derive(Default, Serialize, Deserialize, JoinInput)]
    #[serde(default)]
    struct Totals {
        required_count: u32,
        #[join(optional)]
        #[serde(deserialize_with = "Deserialize::deserialize")]
        optional_count: u32,
    }
    for (slots, expected) in [
        (Counts::slot_specs(), [("aliased", false), ("count", false)]),
        (
            Totals::slot_specs(),
            [("required_count", true), ("optional_count", false)],
        ),
    ] {
        let fields: Vec<_> = slots.iter().map(|slot| (slot.key, slot.required)).collect();
        assert_eq!(fields, expected);
    }
}
