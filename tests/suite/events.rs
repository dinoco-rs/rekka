use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use rekka::{
    Cache, EventSource, FromContext, JobEvent, JobEventKind, JobHandler, RekkaClient, RekkaContext, RekkaError,
    RekkaQueue, RekkaData,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::common::{Events, Gauge, Probe, TestEnv, eventually, ms};

#[derive(Serialize, Deserialize, RekkaQueue, Debug, PartialEq, Clone)]
#[rekka(name = "mail")]
struct MailJob {
    task_id: String,
    to: String,
}

#[derive(Serialize, Deserialize, RekkaQueue, Debug)]
#[rekka(name = "other")]
struct OtherJob {
    task_id: String,
}

async fn send(_job: MailJob, RekkaData(probe): RekkaData<Probe>, h: JobHandler) {
    probe.record(h.task_id(), h.attempt(), 0, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_expose_the_job_and_metadata() {
    let env = TestEnv::new();
    let (probe, events) = (Probe::new(), Events::default());
    let q = env
        .builder()
        .data_arc(probe.clone())
        .on_event(events.handler())
        .register::<MailJob>(|w| w.build_fn(send))
        .start()
        .await
        .unwrap();

    let job = MailJob { task_id: "e1".into(), to: "a@b.c".into() };
    q.immediate(job.clone()).await.unwrap();
    assert!(eventually(Duration::from_secs(3), || events.kinds("e1").len() == 2).await);

    let all = events.all();
    let started = &all[0];
    assert!(started.is_started() && !started.is_final());
    let done = &all[1];
    assert!(done.is_success() && done.is_final() && !done.is_failure() && !done.is_retry());
    assert_eq!(done.source(), EventSource::Queue);
    assert_eq!(done.job_name(), "mail");
    assert_eq!(done.task_id(), Some("e1"));
    assert_eq!(done.attempt(), 1);
    assert!(done.elapsed().is_some());
    assert!(done.is::<MailJob>() && !done.is::<OtherJob>());
    assert_eq!(done.get_job::<MailJob>(), Some(job));
    assert!(done.get_job::<OtherJob>().is_none());
    q.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn panicking_event_handler_does_not_break_workers() {
    let env = TestEnv::new();
    let probe = Probe::new();
    let seen = Arc::new(AtomicUsize::new(0));
    let q = env
        .builder()
        .data_arc(probe.clone())
        .on_event({
            let seen = seen.clone();
            move |e: JobEvent| {
                seen.fetch_add(1, Ordering::SeqCst);
                if e.kind() == JobEventKind::Succeeded {
                    panic!("event handler bug");
                }
            }
        })
        .register::<MailJob>(|w| w.concurrency(2).build_fn(send))
        .start()
        .await
        .unwrap();

    for i in 0..5 {
        q.immediate(MailJob { task_id: format!("p{i}"), to: String::new() }).await.unwrap();
    }
    assert!(eventually(Duration::from_secs(5), || probe.count() == 5).await);
    assert!(eventually(Duration::from_secs(2), || seen.load(Ordering::SeqCst) == 10).await);
    assert_eq!(q.stats::<MailJob>().await.unwrap().running, 0);
    q.shutdown().await.unwrap();
}

fn mail(task_id: impl Into<String>) -> MailJob {
    MailJob { task_id: task_id.into(), to: String::new() }
}

/// Um `async fn` serve de handler como um `fn`, e recebe também os workers recorrentes e o reconcile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_event_handler_receives_every_source() {
    static SEEN: std::sync::Mutex<Vec<JobEvent>> = std::sync::Mutex::new(Vec::new());

    async fn log_event(event: JobEvent) {
        tokio::task::yield_now().await;
        SEEN.lock().unwrap().push(event);
    }

    let env = TestEnv::new();
    let q = env
        .builder()
        .data_arc(Probe::new())
        .on_event(log_event)
        .register::<MailJob>(|w| w.build_fn(send))
        .register_recursive("tick", |w| w.interval(Duration::from_secs(3600)).build_fn(|| async {}))
        .with_reconcile(|| async {}, Duration::from_secs(3600))
        .start()
        .await
        .unwrap();

    let job = MailJob { task_id: "a1".into(), to: "a@b.c".into() };
    q.immediate(job.clone()).await.unwrap();
    let kinds = |source: EventSource| -> Vec<JobEventKind> {
        SEEN.lock().unwrap().iter().filter(|e| e.source() == source).map(JobEvent::kind).collect()
    };
    for source in [EventSource::Queue, EventSource::Recursive, EventSource::Reconcile] {
        let done = eventually(Duration::from_secs(5), || kinds(source).len() == 2).await;
        assert!(done, "{source:?}: {:?}", kinds(source));
        assert_eq!(kinds(source), [JobEventKind::Started, JobEventKind::Succeeded], "{source:?}");
    }
    let last = SEEN.lock().unwrap().iter().rev().find(|e| e.is::<MailJob>()).cloned().unwrap();
    assert_eq!(last.get_job::<MailJob>(), Some(job));
    q.shutdown().await.unwrap();
}

/// Com o handler parado, os jobs continuam executando; os eventos são tratados um de cada vez, na
/// ordem em que aconteceram, e o `shutdown()` espera todos.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn async_event_handler_runs_in_the_background_and_shutdown_waits_for_it() {
    let env = TestEnv::new();
    let (probe, events, gauge) = (Probe::new(), Events::default(), Arc::new(Gauge::default()));
    let gate = Arc::new(Semaphore::new(0));
    let q = env
        .builder()
        .data_arc(probe.clone())
        .on_event({
            let (events, gauge, gate) = (events.handler(), gauge.clone(), gate.clone());
            let events = Arc::new(events);
            move |event: JobEvent| {
                let (events, gauge, gate) = (events.clone(), gauge.clone(), gate.clone());
                async move {
                    let _running = gauge.enter();
                    gate.acquire().await.unwrap().forget();
                    events(event);
                }
            }
        })
        .register::<MailJob>(|w| w.concurrency(4).build_fn(send))
        .start()
        .await
        .unwrap();

    q.immediate_many((0..20).map(|i| mail(format!("b{i}")))).await.unwrap();
    assert!(eventually(Duration::from_secs(5), || probe.count() == 20).await, "a job waited for the event handler");
    assert_eq!(events.all().len(), 0);

    let shutdown = tokio::spawn({
        let q = q.clone();
        async move { q.shutdown().await }
    });
    tokio::time::sleep(ms(300)).await;
    assert!(!shutdown.is_finished(), "shutdown must wait for the queued events");

    gate.add_permits(40);
    tokio::time::timeout(Duration::from_secs(5), shutdown).await.unwrap().unwrap().unwrap();
    assert_eq!(events.all().len(), 40);
    assert_eq!(gauge.max(), 1, "events are handled one at a time");
    for i in 0..20 {
        assert_eq!(events.kinds(&format!("b{i}")), [JobEventKind::Started, JobEventKind::Succeeded]);
    }
}

/// O pânico, antes ou depois de um `.await`, perde só o próprio evento.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn panicking_async_event_handler_loses_only_that_event() {
    let env = TestEnv::new();
    let (probe, events) = (Probe::new(), Events::default());
    let q = env
        .builder()
        .data_arc(probe.clone())
        .on_event({
            let handled = Arc::new(events.handler());
            move |event: JobEvent| {
                assert_ne!(event.task_id(), Some("before"), "event handler bug");
                let handled = handled.clone();
                async move {
                    tokio::task::yield_now().await;
                    assert_ne!(event.task_id(), Some("after"), "event handler bug");
                    handled(event);
                }
            }
        })
        .register::<MailJob>(|w| w.concurrency(1).build_fn(send))
        .start()
        .await
        .unwrap();

    q.immediate_many(["p1", "before", "p2", "after", "p3"].map(mail)).await.unwrap();
    assert!(eventually(Duration::from_secs(5), || probe.count() == 5).await);
    q.shutdown().await.unwrap();
    for id in ["p1", "p2", "p3"] {
        assert_eq!(events.kinds(id), [JobEventKind::Started, JobEventKind::Succeeded], "{id}");
    }
    assert_eq!(events.all().len(), 6);
}

/// Um handler que não termina não segura o encerramento além do `shutdown_timeout`, nem o `abort()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stuck_async_event_handler_does_not_block_a_bounded_shutdown() {
    let env = TestEnv::new();
    let probe = Probe::new();
    let builder = || {
        env.builder()
            .data_arc(probe.clone())
            .on_event(|_: JobEvent| std::future::pending::<()>())
            .register::<MailJob>(|w| w.build_fn(send))
    };

    let q = builder().shutdown_timeout(ms(300)).start().await.unwrap();
    q.immediate(mail("s1")).await.unwrap();
    assert!(eventually(Duration::from_secs(3), || probe.count() == 1).await);
    let started = Instant::now();
    let res = tokio::time::timeout(Duration::from_secs(5), q.shutdown()).await.expect("bounded by shutdown_timeout");
    res.expect("no job was abandoned");
    assert!(started.elapsed() >= ms(300), "the handler has until the timeout");

    let q = builder().start().await.unwrap();
    q.immediate(mail("s2")).await.unwrap();
    assert!(eventually(Duration::from_secs(3), || probe.count() == 2).await);
    q.abort();
    tokio::time::timeout(Duration::from_secs(5), q.join()).await.expect("abort drops the events").unwrap();
}

/// Um handler que nunca espera de verdade, com a fila sempre cheia, também respeita o timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn busy_async_event_handler_respects_the_shutdown_timeout() {
    let env = TestEnv::new();
    let (probe, handled) = (Probe::new(), Arc::new(AtomicUsize::new(0)));
    let q = env
        .builder()
        .data_arc(probe.clone())
        .on_event({
            let handled = handled.clone();
            move |_: JobEvent| {
                std::thread::sleep(ms(5));
                handled.fetch_add(1, Ordering::SeqCst);
                async {}
            }
        })
        .shutdown_timeout(ms(300))
        .register::<MailJob>(|w| w.concurrency(64).build_fn(send))
        .start()
        .await
        .unwrap();

    q.immediate_many((0..1000).map(|i| mail(format!("c{i}")))).await.unwrap();
    assert!(eventually(Duration::from_secs(5), || probe.count() == 1000).await);
    // 2000 eventos a 5 ms levariam 10 s.
    let started = Instant::now();
    q.shutdown().await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(3), "{:?}", started.elapsed());
    assert!(handled.load(Ordering::SeqCst) < 2000);
}

/// Extractor próprio que falha em tempo de execução para metade dos eventos.
struct Odd;

impl FromContext for Odd {
    fn from_context(cx: &RekkaContext) -> rekka::Result<Self> {
        assert!(cx.job().is_none(), "an event handler is not a job");
        let calls = cx.data::<AtomicUsize>().ok_or(RekkaError::MissingData("calls"))?;
        if calls.fetch_add(1, Ordering::SeqCst) % 2 == 0 { Ok(Self) } else { Err(RekkaError::InvalidKey) }
    }
}

/// Depois do evento, o handler (síncrono ou async) recebe extractors, como o de um job.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_handlers_take_extractors() {
    fn log_sync(event: JobEvent, RekkaData(log): RekkaData<Events>) {
        log.handler()(event);
    }

    async fn log_async(event: JobEvent, client: RekkaClient, RekkaData(log): RekkaData<Events>, _cache: Cache) {
        // Uma viagem ao Redis de verdade, com o mesmo prefixo das filas.
        client.stats::<MailJob>().await.unwrap();
        log.handler()(event);
    }

    let env = TestEnv::new();
    for (i, builder) in [env.builder().on_event(log_sync), env.builder().on_event(log_async)].into_iter().enumerate() {
        let log = Arc::new(Events::default());
        let q = builder
            .data_arc(Probe::new())
            .data_arc(log.clone())
            .register::<MailJob>(|w| w.build_fn(send))
            .start()
            .await
            .unwrap();
        let id = format!("x{i}");
        q.immediate(mail(&id)).await.unwrap();
        let logged = eventually(Duration::from_secs(5), || log.kinds(&id).len() == 2).await;
        assert!(logged, "{id}: {:?}", log.kinds(&id));
        assert_eq!(log.kinds(&id), [JobEventKind::Started, JobEventKind::Succeeded]);
        q.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_extractor_drops_only_that_event() {
    let env = TestEnv::new();
    let (probe, handled) = (Probe::new(), Arc::new(AtomicUsize::new(0)));
    let q = env
        .builder()
        .data_arc(probe.clone())
        .data(AtomicUsize::new(0))
        .on_event({
            let handled = handled.clone();
            move |_: JobEvent, _: Odd| {
                handled.fetch_add(1, Ordering::SeqCst);
                async {}
            }
        })
        .register::<MailJob>(|w| w.build_fn(send))
        .start()
        .await
        .unwrap();

    q.immediate_many((0..5).map(|i| mail(format!("o{i}")))).await.unwrap();
    assert!(eventually(Duration::from_secs(5), || probe.count() == 5).await);
    q.shutdown().await.unwrap();
    assert_eq!(handled.load(Ordering::SeqCst), 5, "10 events, every other one dropped");
}

/// Como nos handlers de job, o que falta aparece no `start()`, e não no primeiro evento.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn event_handler_extractors_are_validated_at_start() {
    struct NotRegistered;
    async fn needs_data(_event: JobEvent, _data: RekkaData<NotRegistered>) {}
    fn needs_job(_event: JobEvent, _handler: JobHandler) {}

    let env = TestEnv::new();
    let res = env.builder().on_event(needs_data).start().await;
    assert!(matches!(res, Err(RekkaError::MissingData(name)) if name.contains("NotRegistered")));
    let res = env.builder().on_event(needs_job).start().await;
    assert!(matches!(res, Err(RekkaError::InvalidConfig(msg)) if msg.contains("JobHandler")));
}
