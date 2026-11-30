//! Real graph declarations for repository tests that do not run business nodes.

use std::{
    collections::{BTreeSet, HashMap},
    sync::Arc,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    Edge, Graph, JoinInput, Node, NodeError,
    graph::{JoinSlot, MergeMode, NodeKind, SlotSpec},
};

#[derive(Serialize, Deserialize)]
#[serde(transparent)]
struct FixtureValue(Value);

impl JoinInput for FixtureValue {
    type Slots = fn(&'static str) -> JoinSlot<Self, Self>;

    fn slots() -> Self::Slots {
        JoinSlot::append
    }

    fn slot_specs() -> Vec<SlotSpec> {
        // Each fixture node declares its slots from the incoming edges in its graph.
        Vec::new()
    }
}

struct FixtureNode {
    slots: Option<Vec<SlotSpec>>,
}

impl Node<()> for FixtureNode {
    type In = FixtureValue;
    type Out = FixtureValue;

    fn slots(&self) -> Option<Vec<SlotSpec>> {
        self.slots.clone()
    }

    async fn execute(&self, _: &mut (), input: FixtureValue) -> Result<FixtureValue, NodeError> {
        Ok(input)
    }
}

pub fn slot_key(source: &'static str) -> &'static str {
    source.rsplit('.').next().unwrap_or(source)
}

pub fn graph(
    workflow_id: &str,
    nodes: &[(&'static str, NodeKind, Option<&str>)],
    edges: &[(&'static str, &'static str)],
) -> Arc<Graph<()>> {
    let mut builder = Graph::builder(workflow_id, workflow_id, ());
    let mut subgraphs = BTreeSet::new();
    let mut join_targets: HashMap<&'static str, Vec<&'static str>> = HashMap::new();
    for &(name, kind, subgraph) in nodes {
        if kind == NodeKind::Join {
            join_targets.insert(name, Vec::new());
        }
        let mut current = subgraph;
        while let Some(id) = current {
            subgraphs.insert(id);
            current = id.rsplit_once('.').map(|(parent, _)| parent);
        }
    }
    for &(source, destination) in edges {
        if let Some(keys) = join_targets.get_mut(destination) {
            let key = slot_key(source);
            if !keys.contains(&key) {
                keys.push(key);
            }
        }
    }
    for id in subgraphs {
        builder = builder.subgraph(id, id);
    }
    let mut node_keys = HashMap::new();
    for &(name, _, subgraph) in nodes {
        let slots = join_targets.get(name).map(|keys| {
            keys.iter()
                .map(|&key| SlotSpec::new::<FixtureValue>(key, MergeMode::Append, true))
                .collect()
        });
        let node = FixtureNode { slots };
        let (next, key) = match subgraph {
            Some(owner) => {
                let (parent, local) = name.rsplit_once('.').expect("qualified fixture node");
                assert_eq!(parent, owner);
                builder.node_in_subgraph_with_key(owner, local, node, name, "")
            }
            None => builder.node_key_with(name, node, name, ""),
        };
        builder = next;
        node_keys.insert(name, key);
    }
    for &(source, destination) in edges {
        let from = Edge::from(&node_keys[source]);
        let dst = &node_keys[destination];
        let edge = if join_targets.contains_key(destination) {
            let slot = dst.slots()(slot_key(source));
            from.success_to((dst, slot)).direct()
        } else {
            from.success_to(dst).direct()
        };
        builder = builder.edge(edge);
    }
    Arc::new(builder.build().unwrap())
}

#[test]
fn affected_join_depths_include_root_and_deduplicate_siblings() {
    use NodeKind::{Join, Normal};
    let graph = graph(
        "depths",
        &[
            ("start", Normal, None),
            ("root_join", Join, None),
            ("group.producer", Normal, Some("group")),
            ("group.first", Join, Some("group")),
            ("group.second", Join, Some("group")),
        ],
        &[
            ("start", "root_join"),
            ("root_join", "group.first"),
            ("root_join", "group.second"),
            ("group.producer", "root_join"),
            ("group.producer", "group.first"),
            ("group.producer", "group.second"),
        ],
    );
    let rules = graph.settlement_rules();
    assert_eq!(rules.affected_scope_depths("group.producer"), &[0, 1]);
    assert_eq!(rules.affected_scope_depths("start"), &[0]);
    assert!(rules.affected_scope_depths("root_join").is_empty());
    assert!(rules.affected_scope_depths("group.first").is_empty());
}
