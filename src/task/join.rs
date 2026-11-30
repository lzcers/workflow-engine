//! 纯 Rust 的槽位驱动 JOIN 状态推进：单趟不动点 + 作用域缓存 + 多轮历史失败隔离。
//!
//! 裁决规则：
//! 1. **实时失败传播**：本作用域（含后代）内**本轮**存在 `failed` 上游 → 立即级联失败；
//! 2. **活跃上游等待**：等待实际匹配的活跃任务。只互相等待、没有其它阻塞者的一组 collecting JOIN 以循环等待失败；
//! 3. **槽位终态验收**：所有上游终结后，逐个检查 `rule.required_slots` 是否均已收到贡献（存在于 `contributed_slots`）→
//!    任一必填槽缺失则立即标 `failed`，全部满足则转 `pending` 并物化 `Append` 槽位。

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use petgraph::{algo::kosaraju_scc, graphmap::DiGraphMap};

use super::{JoinRule, TaskStatus};

const UPSTREAM_FAILED_ERR: &str = "upstream dependency failed";
const UPSTREAM_UNSATISFIED_ERR: &str = "upstream dependency did not contribute";
const JOIN_WAIT_CYCLE_ERR: &str = "cyclic JOIN dependency";

/// 参与 JOIN 判定的最小任务快照（不搬运普通任务的 `input_json`）。
#[derive(Debug, Clone)]
pub(crate) struct RunTask {
    pub task_id: i64,
    pub name: String,
    pub status: TaskStatus,
    pub scope_id: Option<i64>,
    /// 仅对 `collecting` JOIN 填充：已收到至少一次贡献的槽位键名。
    pub contributed_slots: Vec<String>,
}

/// 参与 JOIN 作用域匹配的子图实例快照。
#[derive(Debug, Clone, Copy, sqlx::FromRow)]
pub(crate) struct RunScope {
    pub scope_id: i64,
    pub parent_scope_id: Option<i64>,
}

/// 本次结算需要写回数据库的 JOIN 状态变更。
#[derive(Debug, Default)]
pub(crate) struct JoinTransitions {
    pub failed: Vec<(i64, &'static str)>,
    pub ready: Vec<(i64, String)>,
}

enum Verdict {
    WaitingOnWork,
    WaitingOnJoins(Vec<usize>),
    Ready,
    Failed(&'static str),
}

struct RunIndex<'a> {
    tasks_by_name: HashMap<&'a str, Vec<usize>>,
    children_by_parent: HashMap<Option<i64>, Vec<i64>>,
    local_scopes_cache: HashMap<Option<i64>, HashSet<Option<i64>>>,
}

impl<'a> RunIndex<'a> {
    fn build(tasks: &'a [RunTask], scopes: &[RunScope]) -> Self {
        let mut tasks_by_name: HashMap<&'a str, Vec<usize>> = HashMap::new();
        for (idx, task) in tasks.iter().enumerate() {
            tasks_by_name.entry(task.name.as_str()).or_default().push(idx);
        }

        let mut children_by_parent: HashMap<Option<i64>, Vec<i64>> = HashMap::new();
        for scope in scopes {
            children_by_parent
                .entry(scope.parent_scope_id)
                .or_default()
                .push(scope.scope_id);
        }

        Self {
            tasks_by_name,
            children_by_parent,
            local_scopes_cache: HashMap::new(),
        }
    }

    fn ensure_local_scopes(&mut self, root: Option<i64>) {
        if self.local_scopes_cache.contains_key(&root) {
            return;
        }
        let mut visited = HashSet::new();
        let mut stack = vec![root];
        while let Some(scope_id) = stack.pop() {
            if !visited.insert(scope_id) {
                continue;
            }
            if let Some(children) = self.children_by_parent.get(&scope_id) {
                for &child in children {
                    stack.push(Some(child));
                }
            }
        }
        self.local_scopes_cache.insert(root, visited);
    }

    /// 计算多轮汇合的失败隔离截断 ID：若同作用域内已有更早进入终态的同名 JOIN，
    /// 则忽略早于上一轮 JOIN 创建的历史 `failed` 上游，防止失败回边重跑时被历史失败毒化。
    fn failure_cutoff(&self, join_task: &RunTask, tasks: &[RunTask], statuses: &[TaskStatus]) -> i64 {
        let Some(indices) = self.tasks_by_name.get(join_task.name.as_str()) else {
            return 0;
        };
        indices
            .iter()
            .filter_map(|&idx| {
                let candidate = &tasks[idx];
                (candidate.scope_id == join_task.scope_id
                    && candidate.task_id < join_task.task_id
                    && !statuses[idx].is_active())
                .then_some(candidate.task_id)
            })
            .max()
            .unwrap_or(0)
    }

    fn evaluate(
        &mut self,
        join_idx: usize,
        rule: &JoinRule,
        tasks: &[RunTask],
        statuses: &[TaskStatus],
    ) -> Verdict {
        let join_task = &tasks[join_idx];
        let cutoff = self.failure_cutoff(join_task, tasks, statuses);
        self.ensure_local_scopes(join_task.scope_id);
        let local_scopes = &self.local_scopes_cache[&join_task.scope_id];
        let local_upstreams = rule
            .local_upstreams
            .iter()
            .filter_map(|name| self.tasks_by_name.get(name.as_str()))
            .flatten()
            .copied()
            .filter(|&idx| idx != join_idx && local_scopes.contains(&tasks[idx].scope_id));

        // 1) 本作用域内本轮上游失败则立即级联失败。
        if local_upstreams
            .clone()
            .any(|idx| tasks[idx].task_id > cutoff && statuses[idx] == TaskStatus::Failed)
        {
            return Verdict::Failed(UPSTREAM_FAILED_ERR);
        }

        // 2) 仍有可运行的上游时继续等待。否则记录具体阻塞 JOIN 的快照下标。
        let mut blockers = Vec::new();
        for idx in local_upstreams {
            match statuses[idx] {
                TaskStatus::Pending | TaskStatus::Running => return Verdict::WaitingOnWork,
                TaskStatus::Collecting => blockers.push(idx),
                _ => {}
            }
        }
        if !blockers.is_empty() {
            return Verdict::WaitingOnJoins(blockers);
        }

        // 3) 所有上游均已终结：按必填槽位是否收到有效贡献做终态裁决。
        for req_slot in &rule.required_slots {
            if !join_task.contributed_slots.iter().any(|k| k == req_slot) {
                return Verdict::Failed(UPSTREAM_UNSATISFIED_ERR);
            }
        }
        Verdict::Ready
    }
}

/// 有边指向分量外的 JOIN 时，等待其执行、失败或下一轮结算。
fn fail_closed_cycles(waits: &DiGraphMap<usize, ()>, failed: &mut Vec<(usize, &'static str)>) {
    for component in kosaraju_scc(waits) {
        if component.len() < 2 {
            continue;
        }
        let members: HashSet<_> = component.iter().copied().collect();
        if component.iter().all(|&idx| {
            waits
                .neighbors(idx)
                .all(|blocker| members.contains(&blocker))
        }) {
            failed.extend(component.into_iter().map(|idx| (idx, JOIN_WAIT_CYCLE_ERR)));
        }
    }
}

/// 单趟不动点推进：失败级联到达不动点的最后一轮直接产出 `ready`，不再重复评估第二遍。
pub(crate) fn advance_joins(
    tasks: &[RunTask],
    scopes: &[RunScope],
    rules: &HashMap<Arc<str>, JoinRule>,
) -> JoinTransitions {
    if rules.is_empty() || !tasks.iter().any(|t| t.status == TaskStatus::Collecting) {
        return JoinTransitions::default();
    }

    let mut statuses: Vec<TaskStatus> = tasks.iter().map(|t| t.status).collect();
    let mut transitions = JoinTransitions::default();
    let mut index = RunIndex::build(tasks, scopes);

    loop {
        let mut newly_failed = Vec::new();
        let mut ready = Vec::new();
        let mut waits = DiGraphMap::new();
        for (idx, task) in tasks.iter().enumerate() {
            if statuses[idx] != TaskStatus::Collecting {
                continue;
            }
            let Some(rule) = rules.get(task.name.as_str()) else {
                continue;
            };
            match index.evaluate(idx, rule, tasks, &statuses) {
                Verdict::Failed(reason) => newly_failed.push((idx, reason)),
                Verdict::Ready => ready.push((task.task_id, task.name.clone())),
                Verdict::WaitingOnJoins(blockers) => {
                    for blocker in blockers {
                        waits.add_edge(idx, blocker, ());
                    }
                }
                Verdict::WaitingOnWork => {}
            }
        }
        if newly_failed.is_empty() && waits.edge_count() > 0 {
            fail_closed_cycles(&waits, &mut newly_failed);
        }
        if newly_failed.is_empty() {
            transitions.ready = ready;
            break;
        }
        for (idx, reason) in newly_failed {
            statuses[idx] = TaskStatus::Failed;
            transitions.failed.push((tasks[idx].task_id, reason));
        }
    }

    transitions
}
