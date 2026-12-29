use std::sync::Arc;
use std::time::Duration;

use rekka::{
    Enqueued, FromContext, JobEvent, JobEventKind, JobHandler, Queues, RekkaClient, RekkaContext, RekkaData,
    RekkaError, RekkaQueue, Removed, RetryPolicy, StepResult,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::common::{Events, Probe, TestEnv, eventually, eventually_async, ms};
use crate::outage::RedisProxy;

/// Job de entrada: o workflow só começa por ele.
#[derive(Serialize, Deserialize, RekkaQueue, Clone)]
#[rekka(name = "signup")]
struct Signup {
    task_id: String,
    account: i64,
    value: i64,
    mode: String,
}

fn signup(id: &str, account: i64, mode: &str) -> Signup {
    Signup { task_id: id.into(), account, value: 1, mode: mode.into() }
}

/// Passa de um passo para o outro.
#[derive(Serialize, Deserialize)]
struct Account {
    account: i64,
    value: i64,
    mode: String,
    trail: Vec<String>,
}

struct Gate {
    started: Notify,
    release: Notify,
}

fn gate() -> Arc<Gate> {
    Arc::new(Gate { started: Notify::new(), release: Notify::new() })
}

/// Cada execução de passo fica no probe como `<fila>@<task_id>`.
fn record(probe: &Probe, h: &JobHandler, value: i64) {
    probe.record(&format!("{}@{}", h.queue(), h.task_id()), h.attempt(), value, 0);
}

/// `JobHandler` é um extractor como os outros: aqui no meio dos argumentos.
async fn create(job: Signup, h: JobHandler, RekkaData(probe): RekkaData<Probe>) -> Result<Account, String> {
    record(&probe, &h, job.value);
    Ok(Account { account: job.account, value: job.value + 1, mode: job.mode, trail: vec![h.queue().to_owned()] })
}

async fn validate(
    mut acc: Account,
    RekkaData(probe): RekkaData<Probe>,
    h: JobHandler,
) -> Result<StepResult<Account>, String> {
    record(&probe, &h, acc.value);
    match acc.mode.as_str() {
        "fail_once" if h.attempt() == 1 => return Err("validation service unavailable".into()),
        "cancel" => return Ok(h.cancel().into()),
        "finish" => return Ok(h.success().into()),
        _ => {}
    }
    acc.value *= 10;
    acc.trail.push(h.queue().to_owned());
    Ok(StepResult::Next(acc))
}

/// Extractor próprio que lê a execução atual do contexto.
struct TaskId(String);

impl FromContext for TaskId {
    fn from_context(cx: &RekkaContext) -> rekka::Result<Self> {
        let job = cx.job().ok_or_else(|| RekkaError::InvalidConfig("TaskId outside a job".into()))?;
        Ok(TaskId(job.task_id().to_owned()))
    }
}

async fn notify(acc: Account, TaskId(id): TaskId, RekkaData(probe): RekkaData<Probe>, h: JobHandler) {
    assert_eq!(id, h.task_id());
    assert_eq!(acc.trail, ["signup", "signup.1"]);
    record(&probe, &h, acc.value);
}

async fn start(env: &TestEnv, probe: &Arc<Probe>, events: &Events) -> Queues {
    env.builder()
        .data_arc(probe.clone())
        .on_event(events.handler())
        .register_workflow(|w| {
            w.concurrency(4)
                .retry(RetryPolicy::RetryAfterRange(ms(100), ms(100)))
                .start_with(create)
                .then(validate)
                .then(notify)
        })
        .start()
        .await
        .unwrap()
}

/// Jobs e listas de espera de qualquer passo (marcas `d:` têm TTL e ficam de fora).
async fn leftovers(env: &TestEnv) -> Vec<String> {
    env.keys("{signup}:*").await.into_iter().filter(|k| k.contains("j:") || k.contains("g:")).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_step_receives_the_previous_output() {
    let env = TestEnv::new();
    let (probe, events) = (Probe::new(), Events::default());
    let q = start(&env, &probe, &events).await;

    q.immediate_many([signup("r1", 1, "ok"), signup("r2", 2, "ok")]).await.unwrap();
    assert!(
        eventually(Duration::from_secs(5), || probe.count_of("signup.2@r1") == 1 && probe.count_of("signup.2@r2") == 1)
            .await,
        "{:?}",
        probe.per_task()
    );

    for id in ["r1", "r2"] {
        let steps = ["signup", "signup.1", "signup.2"].map(|q| probe.runs_of(&format!("{q}@{id}")));
        assert!(steps.iter().all(|runs| runs.len() == 1 && runs[0].attempt == 1));
        assert_eq!(steps.each_ref().map(|runs| runs[0].value), [1, 2, 20], "{id}");
        assert!(steps[0][0].at <= steps[1][0].at && steps[1][0].at <= steps[2][0].at, "steps ran out of order");
    }

    // Cada passo é uma fila própria, com os próprios eventos e o `task_id` da execução.
    assert!(eventually(Duration::from_secs(3), || events.kinds("r1").len() == 6).await);
    let succeeded: Vec<_> = events
        .all()
        .into_iter()
        .filter(|e| e.task_id() == Some("r1") && e.is_success())
        .map(|e| e.job_name())
        .collect();
    assert_eq!(succeeded.len(), 3);
    for name in ["signup", "signup.1", "signup.2"] {
        assert!(succeeded.contains(&name), "{succeeded:?}");
    }

    assert!(eventually_async(Duration::from_secs(3), || async { leftovers(&env).await.is_empty() }).await);
    // Só a fila de entrada recebe jobs do reconcile: os outros passos não gravam a marca.
    assert!(env.keys("{signup}:*:d:*").await.is_empty(), "{:?}", env.keys("{signup}:*:d:*").await);
    assert_eq!(env.keys("{signup}:d:*").await.len(), 2);
    q.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failure_retries_only_that_step() {
    let env = TestEnv::new();
    let (probe, events) = (Probe::new(), Events::default());
    let q = start(&env, &probe, &events).await;

    q.immediate(signup("f1", 1, "fail_once")).await.unwrap();
    assert!(eventually(Duration::from_secs(5), || probe.count_of("signup.2@f1") == 1).await, "{:?}", probe.per_task());

    assert_eq!(probe.count_of("signup@f1"), 1);
    assert_eq!(probe.runs_of("signup.1@f1").iter().map(|r| r.attempt).collect::<Vec<_>>(), [1, 2]);
    // Tentativas contam por passo: o passo seguinte começa da primeira.
    assert_eq!(probe.runs_of("signup.2@f1")[0].attempt, 1);
    let failed = events.all().into_iter().find(|e| e.kind() == JobEventKind::Failed).unwrap();
    assert_eq!((failed.job_name(), failed.error()), ("signup.1", Some("validation service unavailable")));
    q.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_or_success_ends_the_run_at_that_step() {
    let env = TestEnv::new();
    let (probe, events) = (Probe::new(), Events::default());
    let q = start(&env, &probe, &events).await;

    q.immediate_many([signup("c1", 1, "cancel"), signup("s1", 2, "finish")]).await.unwrap();
    assert!(
        eventually(Duration::from_secs(5), || events.kinds("c1").contains(&JobEventKind::Cancelled)
            && events.kinds("s1").iter().filter(|k| **k == JobEventKind::Succeeded).count() == 2)
        .await
    );
    tokio::time::sleep(ms(500)).await;
    assert_eq!((probe.count_of("signup.1@c1"), probe.count_of("signup.2@c1")), (1, 0));
    assert_eq!((probe.count_of("signup.1@s1"), probe.count_of("signup.2@s1")), (1, 0));
    assert!(leftovers(&env).await.is_empty());
    q.shutdown().await.unwrap();
}

async fn quick_create(job: Signup, RekkaData(probe): RekkaData<Probe>, h: JobHandler) -> Result<Account, String> {
    let _key = probe.keys.enter(format!("{}:{}", h.queue(), job.account));
    record(&probe, &h, job.value);
    Ok(Account { account: job.account, value: job.value, mode: job.mode, trail: Vec::new() })
}

async fn slow_step(acc: Account, RekkaData(probe): RekkaData<Probe>, h: JobHandler) -> Result<Account, String> {
    let _key = probe.keys.enter(format!("{}:{}", h.queue(), acc.account));
    record(&probe, &h, acc.value);
    tokio::time::sleep(ms(200)).await;
    Ok(acc)
}

/// A key é calculada do job de entrada e acompanha a execução: em cada passo, no máximo um job
/// por key. O passo de entrada é rápido, então os três jobs da conta 1 chegam juntos ao passo 1:
/// sem a key, rodariam ao mesmo tempo.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrency_key_follows_the_run_through_every_step() {
    let env = TestEnv::new();
    let probe = Probe::new();
    let q = env
        .builder()
        .data_arc(probe.clone())
        .register_workflow::<Signup>(|w| {
            w.concurrency(4)
                .concurrency_by_key(|job| job.account)
                .start_with(quick_create)
                .then(slow_step)
                .then(slow_step)
        })
        .start()
        .await
        .unwrap();

    q.immediate_many([signup("k1", 1, "ok"), signup("k2", 1, "ok"), signup("k3", 1, "ok"), signup("k4", 2, "ok")])
        .await
        .unwrap();
    assert!(
        eventually(Duration::from_secs(10), || ["k1", "k2", "k3", "k4"]
            .iter()
            .all(|id| probe.count_of(&format!("signup.2@{id}")) == 1))
        .await,
        "{:?}",
        probe.per_task()
    );
    assert_eq!(probe.keys.violations(), 0, "two jobs with the same key ran at once in a step");
    assert!(eventually_async(Duration::from_secs(3), || async { leftovers(&env).await.is_empty() }).await);
    let stats = q.stats::<Signup>().await.unwrap();
    assert_eq!(stats.locked_keys, 0);
    q.shutdown().await.unwrap();
}

async fn gated_create(
    job: Signup,
    RekkaData(probe): RekkaData<Probe>,
    RekkaData(gate): RekkaData<Gate>,
    h: JobHandler,
) -> StepResult<Account> {
    record(&probe, &h, job.value);
    gate.started.notify_one();
    gate.release.notified().await;
    StepResult::Next(Account { account: job.account, value: job.value, mode: job.mode, trail: Vec::new() })
}

async fn gated_step(
    acc: Account,
    RekkaData(probe): RekkaData<Probe>,
    RekkaData(gate): RekkaData<Gate>,
    h: JobHandler,
) -> StepResult<Account> {
    record(&probe, &h, acc.value);
    if acc.mode == "gate" {
        gate.started.notify_one();
        gate.release.notified().await;
    }
    StepResult::Next(acc)
}

async fn last(acc: Account, RekkaData(probe): RekkaData<Probe>, h: JobHandler) {
    record(&probe, &h, acc.value);
}

/// `remove` durante o passo de entrada descarta o resultado: o próximo passo nunca começa.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_the_entry_job_while_it_runs_stops_the_run() {
    let env = TestEnv::new();
    let (probe, gate, events) = (Probe::new(), gate(), Events::default());
    let q = env
        .builder()
        .data_arc(probe.clone())
        .data_arc(gate.clone())
        .on_event(events.handler())
        .register_workflow(|w| w.start_with(gated_create).then(last))
        .start()
        .await
        .unwrap();

    q.immediate(signup("rm1", 1, "ok")).await.unwrap();
    gate.started.notified().await;
    assert_eq!(q.remove::<Signup>("rm1").await.unwrap(), Removed::DiscardAfterRun);
    gate.release.notify_one();

    assert!(eventually(Duration::from_secs(3), || events.kinds("rm1").contains(&JobEventKind::Discarded)).await);
    tokio::time::sleep(ms(500)).await;
    assert_eq!(probe.count_of("signup.1@rm1"), 0);
    assert!(leftovers(&env).await.is_empty(), "{:?}", leftovers(&env).await);
    q.shutdown().await.unwrap();
}

/// `purge` com o job de entrada apaga todos os passos e conta os jobs de todos eles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purging_the_entry_queue_purges_every_step() {
    let env = TestEnv::new();
    let (probe, gate) = (Probe::new(), gate());
    let q = env
        .builder()
        .data_arc(probe.clone())
        .data_arc(gate.clone())
        .register_workflow(|w| w.concurrency(1).start_with(create).then(gated_step).then(last))
        .start()
        .await
        .unwrap();

    // Passo 1: um executando (preso no gate) e dois esperando. Entrada: cinco agendados.
    q.immediate(signup("p0", 1, "gate")).await.unwrap();
    gate.started.notified().await;
    q.immediate_many([signup("p1", 1, "ok"), signup("p2", 1, "ok")]).await.unwrap();
    assert!(
        eventually(Duration::from_secs(5), || probe.count_of("signup@p1") + probe.count_of("signup@p2") == 2).await
    );
    for i in 0..5 {
        q.schedule_in(signup(&format!("later{i}"), 1, "ok"), Duration::from_secs(3600)).await.unwrap();
    }

    assert_eq!(q.purge::<Signup>().await.unwrap(), 8);
    assert!(env.keys("{signup}:*").await.is_empty(), "{:?}", env.keys("{signup}:*").await);

    // O passo que estava executando termina, mas não avança nem recria nada.
    gate.release.notify_one();
    tokio::time::sleep(ms(500)).await;
    assert_eq!(probe.count_of("signup.2@p0"), 0);
    assert!(leftovers(&env).await.is_empty(), "{:?}", leftovers(&env).await);
    q.shutdown().await.unwrap();
}

/// O janitor também cuida das filas dos passos: um job perdido no passo 1 volta e segue o fluxo.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn janitor_repairs_step_queues() {
    let env = TestEnv::new();
    let probe = Probe::new();
    let mut redis = env.redis().await;
    let acc = Account { account: 1, value: 7, mode: "ok".into(), trail: vec!["signup".into()] };
    let _: () = redis::cmd("HSET")
        .arg(format!("{}:{{signup}}:1:j:lost", env.prefix))
        .arg(&["p", &serde_json::to_string(&acc).unwrap(), "a", "0", "s", "w"])
        .query_async(&mut redis)
        .await
        .unwrap();

    let q = env
        .builder()
        .cleanup_interval(ms(200))
        .data_arc(probe.clone())
        .register_workflow(|w| w.start_with(create).then(validate).then(notify))
        .start()
        .await
        .unwrap();

    assert!(
        eventually(Duration::from_secs(15), || probe.count_of("signup.2@lost") == 1).await,
        "{:?}",
        probe.per_task()
    );
    assert_eq!(probe.runs_of("signup.2@lost")[0].value, 70);
    assert_eq!(probe.count_of("signup@lost"), 0);
    q.shutdown().await.unwrap();
}

fn account(account: i64, value: i64) -> Account {
    Account { account, value, mode: "ok".into(), trail: vec!["signup".into()] }
}

/// Entrar num passo do meio executa dali em diante, com o `task_id` dado, e nunca os anteriores.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_can_start_at_any_later_step() {
    let env = TestEnv::new();
    let (probe, events) = (Probe::new(), Events::default());
    let q = start(&env, &probe, &events).await;
    let workflow = q.workflow::<Signup>();

    // Pelo nome, pela posição, em lote e com `task_id` numérico.
    assert_eq!(workflow.step("validate").immediate("h1", account(1, 5)).await.unwrap(), Enqueued::Created);
    let mut last = account(1, 7);
    last.trail.push("signup.1".into());
    assert_eq!(workflow.step_at(2).immediate(42, last).await.unwrap(), Enqueued::Created);
    let many = workflow.step("validate").immediate_many([("m1", account(1, 1)), ("m2", account(1, 2))]).await.unwrap();
    assert_eq!(many, [Enqueued::Created, Enqueued::Created]);

    let last_step = |id: &str| probe.runs_of(&format!("signup.2@{id}")).iter().map(|r| r.value).collect::<Vec<_>>();
    assert!(
        eventually(Duration::from_secs(5), || ["h1", "42", "m1", "m2"].iter().all(|id| last_step(id).len() == 1)).await,
        "{:?}",
        probe.per_task()
    );
    assert_eq!(["h1", "42", "m1", "m2"].map(|id| last_step(id)[0]), [50, 7, 10, 20]);
    for id in ["h1", "m1", "m2"] {
        assert_eq!((probe.count_of(&format!("signup@{id}")), probe.count_of(&format!("signup.1@{id}"))), (0, 1));
    }
    assert_eq!((probe.count_of("signup@42"), probe.count_of("signup.1@42")), (0, 0));
    assert!(eventually_async(Duration::from_secs(3), || async { leftovers(&env).await.is_empty() }).await);
    q.shutdown().await.unwrap();
}

/// Num passo vale o mesmo upsert de uma fila: o `task_id` que ainda aguarda recebe a nova entrada.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enqueueing_a_waiting_step_again_replaces_its_input() {
    let env = TestEnv::new();
    let (probe, events) = (Probe::new(), Events::default());
    let q = start(&env, &probe, &events).await;
    let step = q.workflow::<Signup>().step("validate");

    let later = Duration::from_secs(3600);
    assert_eq!(step.schedule_in("u1", account(1, 1), later).await.unwrap(), Enqueued::Created);
    let at = rekka::chrono::Utc::now() + later;
    assert_eq!(step.schedule("u1", account(1, 2), at).await.unwrap(), Enqueued::Updated);
    tokio::time::sleep(ms(400)).await;
    assert_eq!(probe.count(), 0, "a scheduled step ran early");
    // O job de entrada com o mesmo `task_id` é de outra fila: não existe.
    assert_eq!(q.state::<Signup>("u1").await.unwrap(), None);

    assert_eq!(step.schedule_in("u1", account(1, 3), ms(200)).await.unwrap(), Enqueued::Updated);
    assert!(eventually(Duration::from_secs(5), || probe.count_of("signup.2@u1") == 1).await, "{:?}", probe.per_task());
    assert_eq!(probe.runs_of("signup.1@u1").iter().map(|r| r.value).collect::<Vec<_>>(), [3]);
    q.shutdown().await.unwrap();
}

/// Quem entra no meio informa a key, que divide o limite com as execuções vindas da entrada e
/// acompanha os próximos passos.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_input_carries_its_concurrency_key() {
    let env = TestEnv::new();
    let probe = Probe::new();
    let q = env
        .builder()
        .data_arc(probe.clone())
        .register_workflow::<Signup>(|w| {
            w.concurrency(8)
                .concurrency_by_key(|job| job.account)
                .start_with(quick_create)
                .then(slow_step)
                .then(slow_step)
        })
        .start()
        .await
        .unwrap();

    let step = || q.workflow::<Signup>().step_at::<Account>(1);
    let err = step().immediate("k0", account(1, 0)).await.unwrap_err();
    assert!(matches!(&err, RekkaError::InvalidStep(msg) if msg.contains("concurrency_by_key")), "{err}");

    q.immediate_many([signup("k1", 1, "ok"), signup("k2", 1, "ok")]).await.unwrap();
    let keyed = step().concurrency_by_key(|acc| acc.account);
    keyed.immediate_many([("k3", account(1, 0)), ("k4", account(1, 0)), ("k5", account(2, 0))]).await.unwrap();
    assert!(
        eventually(Duration::from_secs(10), || ["k1", "k2", "k3", "k4", "k5"]
            .iter()
            .all(|id| probe.count_of(&format!("signup.2@{id}")) == 1))
        .await,
        "{:?}",
        probe.per_task()
    );
    assert_eq!(probe.keys.violations(), 0, "two jobs with the same key ran at once in a step");
    assert_eq!(probe.count_of("signup.1@k0"), 0);
    q.shutdown().await.unwrap();
}

/// O que daria errado só na execução (ou nunca executaria) falha já no enqueue, sem gravar nada.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_steps_are_rejected() {
    let env = TestEnv::new();
    let q = env
        .builder()
        .data_arc(Probe::new())
        .register_workflow(|w| w.start_with(quick_create).then(slow_step).then(slow_step).then(last))
        .start()
        .await
        .unwrap();
    let workflow = q.workflow::<Signup>();
    let rejected = |res: rekka::Result<Enqueued>, text: &str| match res {
        Err(RekkaError::InvalidStep(msg)) => assert!(msg.contains(text) && msg.contains("`signup`"), "{msg}"),
        other => panic!("expected InvalidStep({text}), got {other:?}"),
    };

    rejected(workflow.step("typo").immediate("x", account(1, 1)).await, "quick_create, slow_step, slow_step, last");
    rejected(workflow.step("slow_step").immediate("x", account(1, 1)).await, "more than one step");
    rejected(workflow.step("quick_create").immediate("x", signup("x", 1, "ok")).await, "entry queue");
    rejected(workflow.step_at(0).immediate("x", signup("x", 1, "ok")).await, "entry queue");
    rejected(workflow.step_at(4).immediate("x", account(1, 1)).await, "no step 4");
    for step in [workflow.step_at(1), workflow.step("last")] {
        let res = step.immediate("x", signup("x", 1, "ok")).await;
        assert!(matches!(&res, Err(RekkaError::Serialization(e)) if e.to_string().contains("trail")), "{res:?}");
    }
    let res = workflow.step("last").immediate("", account(1, 1)).await;
    assert!(matches!(res, Err(RekkaError::InvalidTaskId)), "{res:?}");

    assert!(leftovers(&env).await.is_empty(), "{:?}", leftovers(&env).await);
    q.shutdown().await.unwrap();
}

mod handlers {
    use super::*;

    pub async fn relay<T: Send>(input: T) -> Result<T, String> {
        Ok(input)
    }

    pub struct Checks;

    impl Checks {
        pub async fn check(acc: Account) -> Result<Account, String> {
            Ok(acc)
        }
    }
}

/// O nome do passo é o da função, sem o módulo, o tipo do `impl` nem os argumentos genéricos.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn steps_are_named_after_their_functions() {
    let env = TestEnv::new();
    let probe = Probe::new();
    let q = env
        .builder()
        .data_arc(probe.clone())
        .register_workflow::<Signup>(|w| {
            w.concurrency_by_key(|job| job.account)
                .start_with(quick_create)
                .then(handlers::relay::<Account>)
                .then(handlers::Checks::check)
                .then(last)
        })
        .start()
        .await
        .unwrap();
    let workflow = q.workflow::<Signup>();

    for (i, name) in ["relay", "check", "last"].into_iter().enumerate() {
        let step = workflow.step(name).concurrency_by_key(|acc: &Account| acc.account);
        assert_eq!(step.immediate(name, account(1, i as i64)).await.unwrap(), Enqueued::Created);
    }
    let done = |id: &str| probe.count_of(&format!("signup.3@{id}")) == 1;
    assert!(
        eventually(Duration::from_secs(5), || ["relay", "check", "last"].into_iter().all(done)).await,
        "{:?}",
        probe.per_task()
    );
    q.shutdown().await.unwrap();
}

/// Um processo que só produz não conhece os passos: escolhe pela posição.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producer_enqueues_a_step_by_position() {
    let env = TestEnv::new();
    let (probe, events) = (Probe::new(), Events::default());
    let producer = env.producer().await;
    let workflow = producer.workflow::<Signup>();

    let res = workflow.step("validate").immediate("p1", account(1, 1)).await;
    assert!(matches!(&res, Err(RekkaError::InvalidStep(msg)) if msg.contains("step_at")), "{res:?}");
    assert_eq!(workflow.step_at(1).immediate("p1", account(1, 4)).await.unwrap(), Enqueued::Created);

    let q = start(&env, &probe, &events).await;
    assert!(eventually(Duration::from_secs(5), || probe.count_of("signup.2@p1") == 1).await, "{:?}", probe.per_task());
    assert_eq!((probe.count_of("signup@p1"), probe.runs_of("signup.2@p1")[0].value), (0, 40));
    q.shutdown().await.unwrap();
    producer.shutdown().await.unwrap();
}

/// Com o Redis fora, as entradas vão para o buffer local e chegam, na ordem, cada uma ao seu passo.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn step_inputs_survive_a_redis_outage() {
    let env = TestEnv::new();
    let proxy = RedisProxy::start().await;
    let (probe, events) = (Probe::new(), Events::default());
    let producer = env.builder_at(proxy.url()).start().await.unwrap();
    let q = start(&env, &probe, &events).await;

    proxy.down();
    let workflow = producer.workflow::<Signup>();
    let mut end = account(1, 9);
    end.trail.push("signup.1".into());
    assert_eq!(producer.immediate(signup("b0", 1, "ok")).await.unwrap(), Enqueued::Buffered);
    assert_eq!(workflow.step_at(1).immediate("b1", account(1, 1)).await.unwrap(), Enqueued::Buffered);
    assert_eq!(workflow.step_at(2).immediate("b2", end).await.unwrap(), Enqueued::Buffered);
    assert_eq!(env.buffered(), ["b0", "b1", "b2"]);

    proxy.up().await;
    let runs = |id: &str| ["signup", "signup.1", "signup.2"].map(|step| probe.count_of(&format!("{step}@{id}")));
    assert!(
        eventually(Duration::from_secs(10), || ["b0", "b1", "b2"].iter().all(|id| runs(id)[2] == 1)).await,
        "{:?}",
        probe.per_task()
    );
    assert_eq!(["b0", "b1", "b2"].map(runs), [[1, 1, 1], [0, 1, 1], [0, 0, 1]]);
    producer.shutdown().await.unwrap();
    q.shutdown().await.unwrap();
}

async fn flaky(acc: Account, RekkaData(probe): RekkaData<Probe>, h: JobHandler) -> Result<Account, String> {
    record(&probe, &h, acc.value);
    if acc.value < 0 { Err("negative value".into()) } else { Ok(acc) }
}

/// Retoma no passo em que a execução morreu, com a entrada corrigida.
async fn resume(event: JobEvent, client: RekkaClient) {
    if !event.is_dead() || event.job_name() != "signup.1" {
        return;
    }
    let (Some(id), Some(payload)) = (event.task_id(), event.payload()) else { return };
    let mut acc: Account = serde_json::from_str(payload).unwrap();
    acc.value = -acc.value;
    client.workflow::<Signup>().step("flaky").immediate(id, acc).await.unwrap();
}

/// As duas pontas juntas: um `on_event` com extractor retoma uma execução morta no passo dela.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_handler_resumes_a_dead_run_at_its_step() {
    let env = TestEnv::new();
    let probe = Probe::new();
    let q = env
        .builder()
        .data_arc(probe.clone())
        .on_event(resume)
        .register_workflow(|w| w.retry(RetryPolicy::Cancel).start_with(quick_create).then(flaky).then(last))
        .start()
        .await
        .unwrap();

    q.immediate(Signup { value: -3, ..signup("d1", 1, "ok") }).await.unwrap();
    assert!(eventually(Duration::from_secs(5), || probe.count_of("signup.2@d1") == 1).await, "{:?}", probe.per_task());
    assert_eq!(probe.count_of("signup@d1"), 1, "the first step ran again");
    assert_eq!(probe.runs_of("signup.1@d1").iter().map(|r| r.value).collect::<Vec<_>>(), [-3, 3]);
    q.shutdown().await.unwrap();
}
