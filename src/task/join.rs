//! 纯 Rust 的槽位驱动 JOIN 状态推进：按作用域和任务依赖裁决就绪及收集失败。
//!
//! 裁决规则：
//! 1. Strict 遇到沿当前路径传播的上游失败时进入收集失败；Settled 等待上游终结。
//! 2. **活跃上游等待**：等待实际匹配的活跃任务。只互相等待、没有其它阻塞者的一组 collecting JOIN 以循环等待失败；
//! 3. **槽位终态验收**：所有上游终结后，逐个检查 `rule.required_slots` 是否均已收到贡献（存在于 `contributed_slots`）→
//!    必填槽缺失时交给 worker 路由失败，全部满足时交给 worker 执行节点。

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
    pub parent_task_ids: Vec<i64>,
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
    pub ready: Vec<i64>,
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
            tasks_by_name
                .entry(task.name.as_str())
                .or_default()
                .push(idx);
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

    /// 第一轮共享当前作用域的上游，后续轮次仅接受上一轮 JOIN 派生的任务。
    fn round_members(&self, join: &RunTask, tasks: &[RunTask]) -> Option<HashSet<i64>> {
        let previous = self.tasks_by_name[join.name.as_str()]
            .iter()
            .map(|&idx| &tasks[idx])
            .filter(|other| other.scope_id == join.scope_id && other.task_id < join.task_id)
            .map(|other| other.task_id)
            .max()?;
        let mut children = HashMap::<i64, Vec<i64>>::new();
        for task in tasks {
            for parent in &task.parent_task_ids {
                children.entry(*parent).or_default().push(task.task_id);
            }
        }
        let mut members = HashSet::new();
        let mut stack = vec![previous];
        while let Some(parent) = stack.pop() {
            if members.insert(parent)
                && let Some(next) = children.get(&parent)
            {
                stack.extend(next);
            }
        }
        Some(members)
    }

    fn evaluate(&mut self, join_idx: usize, rule: &JoinRule, tasks: &[RunTask]) -> Verdict {
        let join_task = &tasks[join_idx];
        let members = self.round_members(join_task, tasks);
        self.ensure_local_scopes(join_task.scope_id);
        let local_scopes = &self.local_scopes_cache[&join_task.scope_id];
        let local_upstreams = rule
            .local_upstreams
            .keys()
            .filter_map(|name| self.tasks_by_name.get(name.as_str()))
            .flatten()
            .copied()
            .filter(|&idx| local_scopes.contains(&tasks[idx].scope_id))
            .filter(|&idx| {
                members
                    .as_ref()
                    .is_none_or(|ids| ids.contains(&tasks[idx].task_id))
            });

        // 同一上游可能经过 Settled，也可能另有直接路径；按建图时确定的传播规则判断。
        if local_upstreams.clone().any(|idx| {
            let upstream = &tasks[idx];
            upstream.status == TaskStatus::Failed && rule.local_upstreams[&upstream.name]
        }) {
            return Verdict::Failed(UPSTREAM_FAILED_ERR);
        }

        // 2) 仍有可运行的上游时继续等待。否则记录具体阻塞 JOIN 的快照下标。
        let mut blockers = Vec::new();
        for idx in local_upstreams {
            match tasks[idx].status {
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

/// 收集失败的 JOIN 由 worker 结算，依赖它的下游等到真实的 failed / superseded 终态。
pub(crate) fn advance_joins(
    tasks: &[RunTask],
    scopes: &[RunScope],
    rules: &HashMap<Arc<str>, JoinRule>,
) -> JoinTransitions {
    if rules.is_empty() || !tasks.iter().any(|t| t.status == TaskStatus::Collecting) {
        return JoinTransitions::default();
    }

    let mut transitions = JoinTransitions::default();
    let mut index = RunIndex::build(tasks, scopes);
    let mut waits = DiGraphMap::new();
    let mut failed = Vec::new();
    for (idx, task) in tasks.iter().enumerate() {
        if task.status != TaskStatus::Collecting {
            continue;
        }
        let Some(rule) = rules.get(task.name.as_str()) else {
            continue;
        };
        match index.evaluate(idx, rule, tasks) {
            Verdict::Failed(reason) => failed.push((idx, reason)),
            Verdict::Ready => transitions.ready.push(task.task_id),
            Verdict::WaitingOnJoins(blockers) => {
                for blocker in blockers {
                    waits.add_edge(idx, blocker, ());
                }
            }
            Verdict::WaitingOnWork => {}
        }
    }
    fail_closed_cycles(&waits, &mut failed);
    transitions.failed = failed
        .into_iter()
        .map(|(idx, reason)| (tasks[idx].task_id, reason))
        .collect();
    transitions
}
