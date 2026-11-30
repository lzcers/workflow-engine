//! 图编译期预计算：出边邻接索引与静态 JOIN 结算规则。

use std::{collections::HashMap, sync::Arc};

use super::{Graph, JoinPolicy, MergeMode, SlotSpec};
use crate::task::{JoinRule, SettlementRules};

impl<Ctx> Graph<Ctx> {
    /// 校验通过后构建邻接索引与静态结算规则。
    pub(super) fn finalize(&mut self) {
        self.success_adj.clear();
        for (idx, edge) in self.success_edges.iter().enumerate() {
            self.success_adj
                .entry(edge.src_arc())
                .or_default()
                .push(idx);
        }
        self.failure_adj.clear();
        for (idx, edge) in self.failure_edges.iter().enumerate() {
            self.failure_adj
                .entry(edge.src_arc())
                .or_default()
                .push(idx);
        }

        self.settlement_rules = self.compute_settlement_rules();
    }

    fn compute_settlement_rules(&self) -> SettlementRules {
        // 反向邻接表：O(V + E) 替代全表扫描。
        let mut incoming_all: HashMap<&str, Vec<&str>> = HashMap::new();
        for edge in self.success_edges.iter().chain(&self.failure_edges) {
            incoming_all.entry(edge.dst()).or_default().push(edge.src());
        }

        let mut join_rules = HashMap::new();
        let mut affected_scope_depths: HashMap<Arc<str>, Vec<usize>> = HashMap::new();

        for (name, entry) in &self.nodes {
            let Some(specs) = &entry.slots else {
                continue;
            };
            let rule = self.build_join_rule(name, &entry.scope_path, specs, &incoming_all);
            for upstream in rule.local_upstreams.keys() {
                affected_scope_depths
                    .entry(Arc::from(upstream.as_str()))
                    .or_default()
                    .push(entry.scope_path.len());
            }
            join_rules.insert(name.clone(), rule);
        }
        for depths in affected_scope_depths.values_mut() {
            depths.sort_unstable();
            depths.dedup();
        }
        SettlementRules {
            join_rules,
            affected_scope_depths,
        }
    }

    fn build_join_rule(
        &self,
        dst: &str,
        target_scope: &[Arc<str>],
        specs: &[SlotSpec],
        incoming_all: &HashMap<&str, Vec<&str>>,
    ) -> JoinRule {
        let required_slots: Vec<String> = specs
            .iter()
            .filter(|spec| spec.required)
            .map(|spec| spec.key.to_owned())
            .collect();
        let optional_append_slots: Vec<String> = specs
            .iter()
            .filter(|spec| !spec.required && spec.merge == MergeMode::Append)
            .map(|spec| spec.key.to_owned())
            .collect();

        // 离开目标子图后再进入会创建新实例；沿这样的路径无法向当前 JOIN 贡献。
        let strict = self.nodes[dst].join_policy == JoinPolicy::Strict;
        let mut stack: Vec<_> = incoming_all
            .get(dst)
            .into_iter()
            .flatten()
            .map(|&node| (node, strict))
            .collect();
        let mut local_upstreams = HashMap::new();
        while let Some((node, propagate_failure)) = stack.pop() {
            let entry = &self.nodes[node];
            if node == dst
                || !entry.scope_path.starts_with(target_scope)
                || local_upstreams
                    .get(node)
                    .is_some_and(|&seen| seen || !propagate_failure)
            {
                continue;
            }
            local_upstreams.insert(node.to_owned(), propagate_failure);
            if let Some(preds) = incoming_all.get(node) {
                // 等待关系贯穿 Settled；失败只在绕过它的路径上继续传播。
                let propagate = propagate_failure
                    && !(entry.slots.is_some() && entry.join_policy == JoinPolicy::Settled);
                stack.extend(preds.iter().map(|&pred| (pred, propagate)));
            }
        }

        JoinRule {
            required_slots,
            optional_append_slots,
            local_upstreams,
        }
    }
}
