//! 真实存储上的嵌套进入、退出、XOR-Merge、JOIN 隔离与恢复；同一图验证 SQLite 与 PostgreSQL。
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{collections::HashMap, marker::PhantomData, sync::Arc, time::Duration};
use tokio::sync::{Semaphore, mpsc};
use workflow_engine::{
    Edge, Engine, Failed, Graph, JoinInput, JoinNode, Node, NodeContext, NodeError, TaskRecord,
    workflow,
};

#[derive(Debug, Clone, sqlx::FromRow)]
struct ScopeRow {
    #[allow(dead_code)]
    workflow_id: String,
    scope_id: i64,
    run_id: i64,
    subgraph_id: String,
    parent_scope_id: Option<i64>,
    trigger_task_id: i64,
}

struct Context {
    task: Option<TaskRecord>,
    results: mpsc::UnboundedSender<(TaskRecord, Value)>,
}

impl NodeContext for Context {
    async fn fork(&self, task: &TaskRecord) -> Self {
        Self {
            task: Some(task.clone()),
            results: self.results.clone(),
        }
    }

    async fn on_success(&mut self, task: &TaskRecord, output: &Value) {
        let _ = self.results.send((task.clone(), output.clone()));
    }

    async fn on_error(&mut self, task: &TaskRecord, error: &NodeError) {
        if task.name == "joined" {
            let _ = self.results.send((task.clone(), json!(error)));
        }
    }
}

struct Pass<T>(PhantomData<T>);
fn pass<T>() -> Pass<T> {
    Pass(PhantomData)
}
impl<T: Serialize + DeserializeOwned + Send + Sync + 'static> Node<Context> for Pass<T> {
    type In = T;
    type Out = T;
    async fn execute(&self, _: &mut Context, input: T) -> Result<T, NodeError> {
        Ok(input)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JoinInput)]
struct IndicatorsJoin {
    left: i32,
    right: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, JoinInput)]
struct AnalysisJoin {
    daily: i32,
    indicators: IndicatorsJoin,
}

#[derive(Debug, Clone, Serialize, Deserialize, JoinInput)]
struct ReportsJoin {
    #[join(collect)]
    reports: Vec<AnalysisJoin>,
}

fn nested_graph(context: Context) -> Graph<Context> {
    workflow! {
        workflow_id: "nested-subgraphs";
        title: "Nested subgraphs";
        context: context;
        nodes { start => pass::<Vec<i32>>(), collect => JoinNode::<ReportsJoin>::new(), finish => pass::<ReportsJoin>() }
        subgraph analysis {
            nodes { daily => pass::<i32>(), joined => JoinNode::<AnalysisJoin>::new(), report => pass::<AnalysisJoin>() }
            subgraph indicators {
                nodes { left => pass::<i32>(), right => pass::<i32>(), joined => JoinNode::<IndicatorsJoin>::new() }
                edges {
                    left -> joined::left,
                    right -> joined::right,
                }
            }
            edges {
                daily -> indicators.left,
                daily -> indicators.right,
                daily -> joined::daily,
                indicators.joined -> joined::indicators,
                joined -> report,
            }
        }
        edges {
            start ->+ analysis.daily,
            analysis.report -> collect::reports,
            collect -> finish,
        }
    }
    .unwrap()
}

async fn read_scopes(url: &str, workflow_id: &str) -> Vec<ScopeRow> {
    let sql = "SELECT workflow_id,scope_id,run_id,subgraph_id,parent_scope_id,trigger_task_id FROM scopes WHERE workflow_id=$1 ORDER BY scope_id";
    #[cfg(feature = "sqlite")]
    if url.starts_with("sqlite:") {
        let pool = sqlx::SqlitePool::connect(url).await.unwrap();
        let scopes = sqlx::query_as(sql)
            .bind(workflow_id)
            .fetch_all(&pool)
            .await
            .unwrap();
        pool.close().await;
        return scopes;
    }
    #[cfg(feature = "pg")]
    if url.starts_with("postgres") {
        let pool = sqlx::PgPool::connect(url).await.unwrap();
        let scopes = sqlx::query_as(sql)
            .bind(workflow_id)
            .fetch_all(&pool)
            .await
            .unwrap();
        pool.close().await;
        return scopes;
    }
    panic!("unsupported test backend")
}

async fn read_task_status(url: &str, workflow_id: &str, name: &str) -> Option<String> {
    let sql =
        "SELECT status FROM tasks WHERE workflow_id=$1 AND name=$2 ORDER BY task_id DESC LIMIT 1";
    #[cfg(feature = "sqlite")]
    if url.starts_with("sqlite:") {
        let pool = sqlx::SqlitePool::connect(url).await.unwrap();
        let status = sqlx::query_scalar(sql)
            .bind(workflow_id)
            .bind(name)
            .fetch_optional(&pool)
            .await
            .unwrap();
        pool.close().await;
        return status;
    }
    #[cfg(feature = "pg")]
    if url.starts_with("postgres") {
        let pool = sqlx::PgPool::connect(url).await.unwrap();
        let status = sqlx::query_scalar(sql)
            .bind(workflow_id)
            .bind(name)
            .fetch_optional(&pool)
            .await
            .unwrap();
        pool.close().await;
        return status;
    }
    panic!("unsupported test backend")
}

async fn execute_sql(url: &str, sql: &str) {
    #[cfg(feature = "sqlite")]
    if url.starts_with("sqlite:") {
        let pool = sqlx::SqlitePool::connect(url).await.unwrap();
        sqlx::raw_sql(sql).execute(&pool).await.unwrap();
        pool.close().await;
        return;
    }
    #[cfg(feature = "pg")]
    if url.starts_with("postgres") {
        let pool = sqlx::PgPool::connect(url).await.unwrap();
        sqlx::raw_sql(sql).execute(&pool).await.unwrap();
        pool.close().await;
        return;
    }
    panic!("unsupported test backend")
}

async fn recover_nested(url: &str) {
    let workflow_id = format!("scope-recovery-{}", uuid::Uuid::new_v4());
    let engine = Engine::new(url).await.unwrap();
    let fixture = format!(
        "INSERT INTO tasks(workflow_id,name,status,input_json,attempt,lease_until)
         VALUES('{workflow_id}','outer.inner.start','running','8',1,'2000-01-01T00:00:00.000Z');
         INSERT INTO scopes(workflow_id,run_id,subgraph_id,trigger_task_id)
         SELECT workflow_id,task_id,'outer',task_id FROM tasks WHERE workflow_id='{workflow_id}';
         INSERT INTO scopes(workflow_id,run_id,subgraph_id,parent_scope_id,trigger_task_id)
         SELECT workflow_id,run_id,'outer.inner',scope_id,trigger_task_id FROM scopes
         WHERE workflow_id='{workflow_id}' AND subgraph_id='outer';
         UPDATE tasks SET run_id=task_id, scope_id=(
             SELECT scope_id FROM scopes WHERE workflow_id='{workflow_id}' AND subgraph_id='outer.inner'
         ) WHERE workflow_id='{workflow_id}';"
    );
    execute_sql(url, &fixture).await;
    let scopes = read_scopes(url, &workflow_id).await;
    drop(engine);
    let engine = Engine::new(url).await.unwrap();
    let (results, mut receiver) = mpsc::unbounded_channel();
    let graph = workflow! {
        workflow_id: workflow_id.clone(); title:"Scope recovery";
        context:Context{task:None,results};
        nodes { finish=>pass::<i32>() }
        subgraph outer {
            nodes {report=>pass::<i32>()}
            subgraph inner { nodes {start=>pass::<i32>()} edges{} }
            edges {inner.start->report,}
        }
        edges {outer.report->finish,}
    }
    .unwrap();
    let _workflow = engine.make(graph);
    let tasks = tokio::time::timeout(Duration::from_secs(8), async {
        let mut tasks = HashMap::new();
        for _ in 0..3 {
            let (task, _) = receiver.recv().await.unwrap();
            tasks.insert(task.name.clone(), task);
        }
        tasks
    })
    .await
    .expect("restart must restore ancestors from scopes and resume the old task");
    let start = &tasks["outer.inner.start"];
    assert_eq!(start.scope_id, Some(scopes[1].scope_id));
    assert_eq!(start.attempt, 2);
    assert_eq!(start.task_id, scopes[1].trigger_task_id);
    assert_eq!(tasks["outer.report"].scope_id, Some(scopes[0].scope_id));
    assert_eq!(tasks["finish"].scope_id, None);
    assert_eq!(
        read_scopes(url, &workflow_id).await.len(),
        2,
        "recovery must reuse existing scopes"
    );
}

async fn nested(url: &str) {
    let engine = Engine::new(url).await.unwrap();
    let (results, mut receiver) = mpsc::unbounded_channel();
    let workflow = engine.make(nested_graph(Context {
        task: None,
        results,
    }));
    let run = workflow.submit("start", vec![1, 2, 3]).await.unwrap();
    let (reports, mut collected) = tokio::time::timeout(Duration::from_secs(12), async {
        let mut reports = Vec::new();
        let mut collected = None;
        loop {
            let (task, output) = receiver.recv().await.unwrap();
            assert_eq!(task.run_id, run.run_id);
            match task.name.as_str() {
                "analysis.report" => reports.push((task.scope_id.unwrap(), output)),
                "finish" => {
                    assert_eq!(task.scope_id, None);
                    collected = Some(output["reports"].as_array().unwrap().clone());
                }
                _ => {}
            }
            if reports.len() == 3
                && let Some(outputs) = collected.take()
            {
                break (reports, outputs);
            }
        }
    })
    .await
    .expect("all three nested invocations must complete and collect");
    let (mut ids, mut outputs): (Vec<_>, Vec<_>) = reports.into_iter().unzip();
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 3);
    let expected: Vec<_> = (1..=3)
        .map(|n| json!({"daily": n, "indicators": {"left": n, "right": n}}))
        .collect();
    outputs.sort_by_key(|report| report["daily"].as_i64().unwrap());
    collected.sort_by_key(|report| report["daily"].as_i64().unwrap());
    assert_eq!(outputs, expected);
    assert_eq!(collected, expected);
    let scopes = read_scopes(url, "nested-subgraphs").await;
    let scopes: Vec<_> = scopes.iter().filter(|s| s.run_id == run.run_id).collect();
    assert_eq!(
        scopes.len(),
        6,
        "two ordinary edges share one nested invocation per ETF"
    );
    for scope in scopes {
        if scope.subgraph_id == "analysis" {
            assert_eq!(scope.parent_scope_id, None);
        } else {
            assert_eq!(scope.subgraph_id, "analysis.indicators");
            assert!(ids.contains(&scope.parent_scope_id.unwrap()));
        }
    }
    let direct = workflow
        .submit("analysis.indicators.left", 7)
        .await
        .unwrap();
    let scopes = read_scopes(url, "nested-subgraphs").await;
    let direct_scopes: Vec<_> = scopes
        .iter()
        .filter(|s| s.run_id == direct.run_id)
        .collect();
    assert_eq!(direct_scopes.len(), 2);
    assert_eq!(
        direct_scopes[1].parent_scope_id,
        Some(direct_scopes[0].scope_id)
    );
}

#[derive(Debug, Clone, Serialize, Deserialize, JoinInput)]
struct SignalJoin {
    daily: i32,
    mfi: i32,
}

async fn entry_and_isolated_expansion(url: &str) {
    let engine = Engine::new(url).await.unwrap();
    let (results, mut receiver) = mpsc::unbounded_channel();
    let graph = workflow! {
        workflow_id:"entry-subgraphs";
        title:"Entry correlation";
        context:Context{task:None,results};
        nodes {start=>pass::<Vec<i32>>(),outside=>pass::<SignalJoin>()}
        subgraph batch {
            nodes {daily=>pass::<i32>()}
            subgraph signals {
                nodes {mfi=>pass::<i32>(),joined=>JoinNode::<SignalJoin>::new(),report=>pass::<SignalJoin>()}
                edges {mfi->joined::mfi, joined->report,}
            }
            edges {
                daily->signals.mfi,
                daily->signals.joined::daily,
            }
        }
        edges {
            start ->+ batch.daily,
            start ->+ batch.daily,
            batch.signals.report->outside,
        }
    }
    .unwrap();
    let workflow = engine.make(graph);
    let run = workflow.submit("start", vec![4, 5]).await.unwrap();
    let outputs = tokio::time::timeout(Duration::from_secs(12), async {
        let mut outputs = Vec::new();
        while outputs.len() < 4 {
            let item = receiver.recv().await.unwrap();
            if item.0.name == "outside" {
                outputs.push(item);
            }
        }
        outputs
    })
    .await
    .expect("parallel ->+ edges must create independent invocations");
    let mut pairs = Vec::new();
    for (task, value) in outputs {
        assert_eq!(task.scope_id, None);
        assert_eq!(task.run_id, run.run_id);
        let signal: SignalJoin = serde_json::from_value(value).unwrap();
        pairs.push((signal.daily, signal.mfi));
    }
    pairs.sort_unstable();
    assert_eq!(pairs, [(4, 4), (4, 4), (5, 5), (5, 5)]);
    let scopes = read_scopes(url, "entry-subgraphs").await;
    assert_eq!(
        scopes
            .iter()
            .filter(|scope| scope.run_id == run.run_id)
            .count(),
        8
    );
}

struct PausedProducer(Arc<Semaphore>);
impl Node<Context> for PausedProducer {
    type In = i32;
    type Out = i32;

    async fn execute(&self, context: &mut Context, input: i32) -> Result<i32, NodeError> {
        let _ = context
            .results
            .send((context.task.as_ref().unwrap().clone(), Value::Null));
        self.0.acquire().await.unwrap().forget();
        Ok(input)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JoinInput)]
struct ValuesJoin {
    #[join(collect)]
    values: Vec<i32>,
}

async fn reentry_starts_a_separate_join(url: &str) {
    let engine = Engine::new(url).await.unwrap();
    let (results, mut events) = mpsc::unbounded_channel();
    let gate = Arc::new(Semaphore::new(0));
    let graph = workflow! {
        workflow_id: "join-reentry"; title: "JOIN across re-entry";
        context: Context { task: None, results };
        nodes { relay => pass::<i32>() }
        subgraph group {
            nodes {
                seed => pass::<i32>(), slow => PausedProducer(gate.clone()),
                check => FailOnNegative, joined => JoinNode::<ValuesJoin>::new()
            }
            edges { seed -> joined::values, seed -> check, check -> slow }
        }
        edges { group.slow -> relay, relay -> group.joined::values }
    }
    .unwrap();
    let workflow = engine.make(graph);
    for seed in [-1, 2] {
        let run = workflow.submit("group.seed", seed).await.unwrap();
        let mut next_join = async || {
            loop {
                let (task, output) = events.recv().await.unwrap();
                if task.run_id == run.run_id && task.name == "group.joined" {
                    return (task.scope_id.unwrap(), output);
                }
            }
        };
        let (first_scope, first) = tokio::time::timeout(Duration::from_secs(8), next_join())
            .await
            .expect("the original JOIN must finish independently of the branch that re-enters");
        assert_eq!(first, json!({"values": [seed]}));
        if seed > 0 {
            gate.add_permits(1);
            let (second_scope, second) = tokio::time::timeout(Duration::from_secs(8), next_join())
                .await
                .expect("the relay must contribute to a new JOIN instance");
            assert_ne!(first_scope, second_scope);
            assert_eq!(second, json!({"values": [seed * 10]}));
        }
    }
    workflow.shutdown().await;
}

async fn waits_for_later_upstream_tasks(url: &str) {
    let engine = Engine::new(url).await.unwrap();
    let (results, mut receiver) = mpsc::unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    let graph = workflow! {
        workflow_id: format!("late-upstream-{}", uuid::Uuid::new_v4());
        title: "JOIN waits for tasks that have not been produced";
        context: Context { task: None, results };
        nodes { start => pass::<i32>(), joined => JoinNode::<ValuesJoin>::new(), finish => pass::<ValuesJoin>() }
        subgraph batch {
            nodes { prepare => PausedProducer(release.clone()), worker => pass::<i32>() }
            edges { prepare -> worker, }
        }
        edges {
            start -> batch.worker |> |_| 1,
            start -> batch.prepare |> |_| 2,
            batch.worker -> joined::values,
            joined -> finish,
        }
    }
    .unwrap();
    let workflow = engine.make(graph);
    let (other_results, mut other_receiver) = mpsc::unbounded_channel();
    let other_release = Arc::new(Semaphore::new(0));
    let other_graph = workflow! {
        workflow_id: format!("unrelated-upstream-{}", uuid::Uuid::new_v4());
        title: "Same JOIN name with a different upstream graph";
        context: Context { task: None, results: other_results };
        nodes { start => pass::<i32>(), joined => JoinNode::<ValuesJoin>::new(), finish => pass::<ValuesJoin>() }
        subgraph batch {
            nodes { prepare => PausedProducer(other_release.clone()), worker => pass::<i32>() }
            edges {}
        }
        edges {
            start -> batch.worker,
            start -> batch.prepare,
            batch.worker -> joined::values,
            joined -> finish,
        }
    }
    .unwrap();
    let other_workflow = engine.make(other_graph);
    workflow.submit("start", 0).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        let (mut prepared, mut completed) = (false, false);
        while !prepared || !completed {
            let (task, _) = receiver.recv().await.unwrap();
            assert_ne!(
                task.name, "finish",
                "JOIN ran before the producer completed"
            );
            prepared |= task.name == "batch.prepare";
            completed |= task.name == "batch.worker";
        }
    })
    .await
    .expect("the first worker must finish while the second worker is not created yet");
    other_workflow.submit("start", 3).await.unwrap();
    let other_output = tokio::time::timeout(Duration::from_secs(8), async {
        let mut prepared = false;
        let mut output = None;
        while !prepared || output.is_none() {
            let (task, value) = other_receiver.recv().await.unwrap();
            prepared |= task.name == "batch.prepare";
            if task.name == "finish" {
                output = Some(value);
            }
        }
        output.unwrap()
    })
    .await
    .expect("another workflow's JOIN must ignore its unrelated blocked producer");
    assert_eq!(other_output, json!({"values": [3]}));
    assert_eq!(
        read_task_status(url, workflow.graph().workflow_id(), "joined")
            .await
            .as_deref(),
        Some("collecting"),
        "JOIN must keep collecting while its producer is running"
    );
    release.add_permits(1);
    let output = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let (task, output) = receiver.recv().await.unwrap();
            if task.name == "finish" {
                break output;
            }
        }
    })
    .await
    .expect("JOIN must complete after both worker instances finish");
    let mut values: Vec<i32> = serde_json::from_value(output["values"].clone()).unwrap();
    values.sort();
    assert_eq!(values, [1, 2]);
    other_release.add_permits(1);
}

#[derive(Debug, Clone, Serialize, Deserialize, JoinInput)]
struct SharedValuesJoin {
    #[join(collect)]
    value: Vec<i32>,
}

async fn shared_store_uses_each_graphs_join_rules(url: &str) {
    let engine = Engine::new(url).await.unwrap();
    let (results, mut receiver) = mpsc::unbounded_channel();
    let make = |id: &str, entry: &str| {
        let context = Context {
            task: None,
            results: results.clone(),
        };
        let (builder, entry) = Graph::builder(id, id, context).node_key(entry, pass::<Vec<i32>>());
        let (builder, joined) = builder.node_key("joined", JoinNode::<SharedValuesJoin>::new());
        let (builder, finish) = builder.node_key("finish", pass::<SharedValuesJoin>());
        let graph = builder
            .edge(
                Edge::from(&entry)
                    .success_to((&joined, joined.slots().value()))
                    .expand(),
            )
            .edge(Edge::from(&joined).success_to(&finish).direct())
            .build()
            .unwrap();
        engine.make(graph)
    };
    let orders = make("shared-orders", "charge");
    let billing = make("shared-billing", "invoice");
    orders.submit("charge", [1, 2]).await.unwrap();
    billing.submit("invoice", [3, 4]).await.unwrap();
    let mut outputs = tokio::time::timeout(Duration::from_secs(8), async {
        let mut outputs = Vec::new();
        while outputs.len() < 2 {
            let (task, output) = receiver.recv().await.unwrap();
            if task.name == "finish" {
                outputs.push((task.workflow_id, output));
            }
        }
        outputs
    })
    .await
    .expect("both graphs must claim their own JOIN");
    outputs.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        outputs,
        [
            ("shared-billing".into(), json!({"value": [3, 4]})),
            ("shared-orders".into(), json!({"value": [1, 2]})),
        ]
    );
}

async fn join_wait_cycles(url: &str) {
    #[derive(Serialize, Deserialize, JoinInput)]
    struct Input {
        base: i32,
        extra: Option<i32>,
    }

    let engine = Engine::new(url).await.unwrap();
    let (results, mut events) = mpsc::unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    let graph = workflow! {
        workflow_id: "join-cycles"; title: "JOIN wait cycles"; context: Context { task: None, results };
        nodes { start => pass::<Vec<i32>>() }
        subgraph batch {
            nodes {
                seed => pass::<i32>(), producer => PausedProducer(release.clone()),
                a => JoinNode::<Input>::new(), b => JoinNode::<Input>::new()
            }
            edges {
                seed -> a::base,
                seed -> b::base when(|v| *v > 0),
                seed -> producer when(|v| *v > 0),
                producer -> a::extra,
                a -> b::base when(|v| v.base < 0) |> |v| v.base,
                a -> b::extra |> |v| v.base,
                b -> a::extra on_error |> |e| e.input.base,
            }
        }
        edges { start ->+ batch.seed }
    }.unwrap();
    let workflow = engine.make(graph);
    let run = workflow.submit("start", [1, -1]).await.unwrap();
    let blocked_scope = tokio::time::timeout(Duration::from_secs(8), async {
        let mut producer_scope = None;
        let mut sequential_done = false;
        loop {
            let (task, output) = events.recv().await.unwrap();
            if task.name == "batch.producer" {
                producer_scope = task.scope_id;
            }
            if task.name == "batch.b" {
                assert_eq!(output, json!({"base": -1, "extra": -1}));
                sequential_done = true;
            }
            if sequential_done && let Some(scope_id) = producer_scope {
                break scope_id;
            }
        }
    })
    .await
    .expect("the other scope must finish while the producer is still running");

    // Both positive-input JOINs have their required slot and are waiting on the producer.
    let read_joins = || async {
        let sql = "SELECT status, error FROM tasks WHERE workflow_id=$1 AND run_id=$2
                   AND scope_id=$3 AND name IN ('batch.a', 'batch.b') ORDER BY name";
        match engine.database().pool() {
            #[cfg(feature = "sqlite")]
            workflow_engine::DatabasePool::Sqlite(pool) => {
                sqlx::query_as::<_, (String, Option<String>)>(sql)
                    .bind(&run.workflow_id)
                    .bind(run.run_id)
                    .bind(blocked_scope)
                    .fetch_all(pool)
                    .await
                    .unwrap()
            }
            #[cfg(feature = "pg")]
            workflow_engine::DatabasePool::Postgres(pool) => {
                sqlx::query_as::<_, (String, Option<String>)>(sql)
                    .bind(&run.workflow_id)
                    .bind(run.run_id)
                    .bind(blocked_scope)
                    .fetch_all(pool)
                    .await
                    .unwrap()
            }
        }
    };
    assert_eq!(read_joins().await, vec![("collecting".into(), None); 2]);
    release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(8), async {
        while events.recv().await.unwrap().0.name != "batch.producer" {}
    })
    .await
    .expect("producer must settle");
    // The closed-cycle verdict is routed asynchronously for each JOIN.
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let joins = read_joins().await;
            if joins
                .iter()
                .all(|(status, _)| matches!(status.as_str(), "failed" | "superseded"))
            {
                assert_eq!(
                    joins,
                    vec![("failed".into(), Some("cyclic JOIN dependency".into())); 2]
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cycle failure routing must settle");
}

async fn late_join_contributions_require_a_causal_backedge(url: &str) {
    let engine = Engine::new(url).await.unwrap();
    for recover in [false, true] {
        let (results, _events) = mpsc::unbounded_channel();
        let graph = workflow! {
            workflow_id: format!("rounds-{recover}"); title: "JOIN rounds";
            context: Context { results, task: None };
            nodes { start => pass::<Vec<i32>>(), producer => FailOnNegative, joined => JoinNode::<ValuesJoin>::new() }
            edges {
                start ->* producer,
                producer -> joined::values,
                producer -> joined::values when_error(|e| e.input == -2) |> |_| 99,
                joined -> producer when_error(move |_| recover) |> |_| 7,
            }
        }.unwrap();
        let workflow = engine.make_with(
            graph,
            workflow_engine::WorkerOptions {
                max_concurrency: 1,
                ..Default::default()
            },
        );
        let run = workflow.submit("start", [1, -1, 2, -2]).await.unwrap();
        let tasks = tokio::time::timeout(Duration::from_secs(8), async {
            let sql =
                "SELECT name, status, input_json FROM tasks WHERE run_id = $1 ORDER BY task_id";
            loop {
                let rows: Vec<(String, String, Value)> = match engine.database().pool() {
                    #[cfg(feature = "sqlite")]
                    workflow_engine::DatabasePool::Sqlite(pool) => sqlx::query_as(sql)
                        .bind(run.run_id)
                        .fetch_all(pool)
                        .await
                        .unwrap(),
                    #[cfg(feature = "pg")]
                    workflow_engine::DatabasePool::Postgres(pool) => sqlx::query_as(sql)
                        .bind(run.run_id)
                        .fetch_all(pool)
                        .await
                        .unwrap(),
                };
                if rows.iter().all(|(_, status, _)| {
                    matches!(status.as_str(), "succeeded" | "failed" | "superseded")
                }) {
                    break rows;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("all contributions and the causal recovery must settle");
        workflow.shutdown().await;
        let joins: Vec<_> = tasks
            .iter()
            .filter(|(name, _, _)| name == "joined")
            .map(|(_, status, input)| (status.clone(), input.clone()))
            .collect();
        let expected = if recover {
            vec![
                ("superseded".to_owned(), json!({"values":[10]})),
                ("succeeded".to_owned(), json!({"values":[70]})),
            ]
        } else {
            vec![("failed".to_owned(), json!({"values":[10]}))]
        };
        assert_eq!(joins, expected);
        let late = tasks
            .iter()
            .find(|(name, _, input)| name == "producer" && input == &json!(-2))
            .unwrap();
        assert_eq!(late.1, "failed");
    }
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_nested_scopes_and_entry_correlation() {
    let path = std::env::temp_dir().join(format!("subgraph-{}.db", uuid::Uuid::new_v4()));
    let url = format!("sqlite://{}", path.display());
    nested(&url).await;
    entry_and_isolated_expansion(&url).await;
    recover_nested(&url).await;
    waits_for_later_upstream_tasks(&url).await;
    failure_routes_and_optional_join_slots(&url).await;
    shared_store_uses_each_graphs_join_rules(&url).await;
    join_wait_cycles(&url).await;
    reentry_starts_a_separate_join(&url).await;
    late_join_contributions_require_a_causal_backedge(&url).await;
    let _ = std::fs::remove_file(path);
}

#[cfg(feature = "pg")]
#[tokio::test]
async fn postgres_nested_scopes_and_entry_correlation() {
    let Ok(base_url) = std::env::var("WORKFLOW_ENGINE_TEST_DATABASE_URL") else {
        return;
    };
    let schema = format!("subgraph_exec_{}", uuid::Uuid::new_v4().simple());
    let admin = sqlx::PgPool::connect(&base_url).await.unwrap();
    sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
        .execute(&admin)
        .await
        .unwrap();
    let sep = if base_url.contains('?') { '&' } else { '?' };
    let url = format!("{base_url}{sep}options=-c%20search_path%3D{schema}");

    nested(&url).await;
    entry_and_isolated_expansion(&url).await;
    recover_nested(&url).await;
    waits_for_later_upstream_tasks(&url).await;
    failure_routes_and_optional_join_slots(&url).await;
    shared_store_uses_each_graphs_join_rules(&url).await;
    join_wait_cycles(&url).await;
    reentry_starts_a_separate_join(&url).await;
    late_join_contributions_require_a_causal_backedge(&url).await;

    let _ = sqlx::query(&format!(r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#))
        .execute(&admin)
        .await;
    admin.close().await;
}

struct FailOnNegative;
impl Node<Context> for FailOnNegative {
    type In = i32;
    type Out = i32;

    async fn execute(&self, _: &mut Context, input: i32) -> Result<i32, NodeError> {
        if input < 0 {
            Err(NodeError::permanent("negative input"))
        } else {
            Ok(input * 10)
        }
    }
}

type MaybeCount = Option<u32>;

fn default_optional_count() -> MaybeCount {
    Some(7)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JoinInput)]
struct FallbackAndOptionalJoin {
    base: i32,
    fallback_branch: String,
    #[serde(default = "default_optional_count")]
    optional_branch: Option<u32>,
    #[join(optional)]
    aliased_branch: MaybeCount,
    #[join(optional)]
    #[serde(default = "default_optional_count")]
    defaulted_alias: MaybeCount,
    #[join(optional)]
    #[serde(default)]
    count: u32,
    #[join(collect, optional)]
    counts: Vec<u32>,
    /// 必填槽位通过 XOR 条件分支汇聚（槽位驱动就绪的核心正交能力）。
    xor_result: String,
}

async fn failure_routes_and_optional_join_slots(url: &str) {
    let engine = Engine::new(url).await.unwrap();
    let (results, mut receiver) = mpsc::unbounded_channel();
    let graph = workflow! {
        workflow_id: format!("fallback-optional-{}", uuid::Uuid::new_v4());
        title: "Fallback on_error, optional slot, and XOR-merge into typed JOIN";
        context: Context { task: None, results };
        nodes {
            start => pass::<i32>(),
            flaky => FailOnNegative,
            maybe => pass::<u32>(),
            explicit_none => pass::<MaybeCount>(),
            pos_branch => pass::<i32>(),
            neg_branch => pass::<i32>(),
            joined => JoinNode::<FallbackAndOptionalJoin>::new(),
            finish => pass::<FallbackAndOptionalJoin>(),
        }
        edges {
            start -> joined::base,
            start -> flaky,
            flaky -> joined::fallback_branch |> |v| format!("ok:{v}"),
            flaky -> joined::fallback_branch on_error |> |e| format!("degraded:{}", e.error),
            start -> maybe when(|v| *v > 0) |> |v| u32::try_from(v).unwrap(),
            maybe -> explicit_none |> |_| None,
            explicit_none -> joined::optional_branch,
            explicit_none -> joined::defaulted_alias,
            start -> joined::aliased_branch when(|v| *v < 0) |> |_| None,
            maybe -> joined::aliased_branch,
            maybe -> joined::count,
            maybe -> joined::counts,
            // XOR-Merge：两条互斥条件分支汇入同一个必填槽 xor_result: String。
            start -> pos_branch when(|v| *v >= 0),
            start -> neg_branch when(|v| *v < 0),
            pos_branch -> joined::xor_result |> |v| format!("pos:{v}"),
            neg_branch -> joined::xor_result |> |v| format!("neg:{v}"),
            joined -> finish,
        }
    }
    .unwrap();
    let workflow = engine.make(graph);

    // Skipping the optional source leaves its two defaulted fields absent.
    workflow.submit("start", -1).await.unwrap();
    let first = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let (task, output) = receiver.recv().await.unwrap();
            if task.name == "finish" {
                break serde_json::from_value::<FallbackAndOptionalJoin>(output).unwrap();
            }
        }
    })
    .await
    .expect("degraded fallback + skipped optional + XOR-merge must converge");
    assert_eq!(
        first,
        FallbackAndOptionalJoin {
            base: -1,
            fallback_branch: "degraded:negative input".into(),
            optional_branch: Some(7),
            aliased_branch: None,
            defaulted_alias: Some(7),
            count: 0,
            counts: vec![],
            xor_result: "neg:-1".into(),
        }
    );

    // Explicit None contributes JSON null to both defaulted fields.
    workflow.submit("start", 2).await.unwrap();
    let second = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let (task, output) = receiver.recv().await.unwrap();
            if task.name == "finish" {
                break serde_json::from_value::<FallbackAndOptionalJoin>(output).unwrap();
            }
        }
    })
    .await
    .expect("successful branch + active optional + XOR-merge must converge");
    assert_eq!(
        second,
        FallbackAndOptionalJoin {
            base: 2,
            fallback_branch: "ok:20".into(),
            optional_branch: None,
            aliased_branch: Some(2),
            defaulted_alias: None,
            count: 2,
            counts: vec![2],
            xor_result: "pos:2".into(),
        }
    );

    // 3) Required slot skipped via when(false) settles collecting JOIN as Failed (no zombie).
    let zombie_id = format!("zombie-cleanup-{}", uuid::Uuid::new_v4());
    let (z_tx, mut z_rx) = mpsc::unbounded_channel();
    #[derive(Debug, Clone, Serialize, Deserialize, JoinInput)]
    struct RequiredPair {
        a: i32,
        b: i32,
    }
    let zombie_graph = workflow! {
        workflow_id: zombie_id.clone();
        title: "Missing required slot settles JOIN as failed";
        context: Context { task: None, results: z_tx };
        nodes {
            start => pass::<i32>(),
            a => pass::<i32>(),
            b => pass::<i32>(),
            joined => JoinNode::<RequiredPair>::new(),
            typed_alert => pass::<Failed<RequiredPair>>(),
        }
        edges {
            start -> a,
            start -> b when(|_| false),
            a -> joined::a,
            b -> joined::b,
            joined -> typed_alert on_error,
        }
    }
    .unwrap();
    let zombie_wf = engine.make(zombie_graph);
    zombie_wf.submit("start", 1).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let (task, output) = z_rx.recv().await.unwrap();
            if task.name == "joined" {
                assert_eq!(task.input, json!({"a":1}));
                assert_eq!(
                    output,
                    json!(NodeError::permanent(
                        "upstream dependency did not contribute"
                    ))
                );
                break;
            }
        }
    })
    .await
    .expect("the failure hook must receive the incomplete JOIN input");
    assert_eq!(
        read_task_status(url, &zombie_id, "joined").await.as_deref(),
        Some("failed")
    );
    assert!(
        read_task_status(url, &zombie_id, "typed_alert")
            .await
            .is_none()
    );
}
