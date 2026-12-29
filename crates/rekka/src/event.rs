use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::FutureExt;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::warn;

use crate::client::RekkaClient;
use crate::context::{FromContext, RekkaContext};
use crate::error::{RekkaError, Result};
use crate::job::RekkaQueue;

type SyncFn = Box<dyn Fn(JobEvent, &RekkaContext) -> Result<()> + Send + Sync>;
type AsyncFn = Box<dyn Fn(JobEvent, &RekkaContext) -> Result<Pin<Box<dyn Future<Output = ()> + Send>>> + Send + Sync>;

/// Handler registrado em `on_event`, com o tipo apagado. `Err` é a falha de um extractor.
pub enum EventHandler {
    Sync(SyncFn),
    Async(AsyncFn),
}

/// Marca os handlers de eventos que retornam direto.
pub struct SyncHandler;

/// Marca os handlers de eventos que retornam um future.
pub struct AsyncHandler;

/// Retorno de um handler de eventos: nada (`fn`) ou um future de nada (`async fn`). `Marker`
/// distingue os dois e é sempre inferido.
#[diagnostic::on_unimplemented(
    message = "an event handler returns nothing, or a future of nothing",
    label = "returns `{Self}`",
    note = "the job has already moved on when the handler runs, so there is no one to return an error to: handle it \
            in the handler"
)]
pub trait EventOutput<Marker>: Sized {
    #[doc(hidden)]
    fn erase<F>(call: F) -> EventHandler
    where
        F: Fn(JobEvent, &RekkaContext) -> Result<Self> + Send + Sync + 'static;
}

impl EventOutput<SyncHandler> for () {
    fn erase<F>(call: F) -> EventHandler
    where
        F: Fn(JobEvent, &RekkaContext) -> Result<()> + Send + Sync + 'static,
    {
        EventHandler::Sync(Box::new(call))
    }
}

impl<Fut> EventOutput<AsyncHandler> for Fut
where
    Fut: Future<Output = ()> + Send + 'static,
{
    fn erase<F>(call: F) -> EventHandler
    where
        F: Fn(JobEvent, &RekkaContext) -> Result<Fut> + Send + Sync + 'static,
    {
        EventHandler::Async(Box::new(move |event, cx| Ok(Box::pin(call(event, cx)?))))
    }
}

/// Handler de eventos: `fn(JobEvent, E1, ..., En)`, síncrono ou async. O evento vem sempre
/// primeiro; cada `Ei` é um extractor ([`FromContext`]), como nos handlers de job.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an event handler",
    label = "expected `fn(event: JobEvent, extractors...)`, sync or async, returning nothing",
    note = "the event is always the first argument; `RekkaData<T>` and the other extractors (types implementing \
            `FromContext`, up to 8) come after it",
    note = "the job has already moved on when the handler runs, so there is no one to return an error to: handle it \
            in the handler"
)]
pub trait EventFn<M>: Send + Sync + 'static {
    #[doc(hidden)]
    fn into_handler(self) -> EventHandler;

    fn validate(cx: &RekkaContext) -> Result<()>;
}

macro_rules! impl_event_handlers {
    ($($E:ident),*) => {
        impl<F, R, Marker, $($E,)*> EventFn<(Marker, $($E,)*)> for F
        where
            F: Fn(JobEvent, $($E,)*) -> R + Send + Sync + 'static,
            R: EventOutput<Marker>,
            $($E: FromContext,)*
        {
            #[allow(non_snake_case, unused_variables)]
            fn into_handler(self) -> EventHandler {
                R::erase(move |event, cx| {
                    $(let $E = $E::from_context(cx)?;)*
                    Ok(self(event, $($E,)*))
                })
            }

            #[allow(unused_variables)]
            fn validate(cx: &RekkaContext) -> Result<()> {
                $($E::validate(cx)?;)*
                Ok(())
            }
        }
    };
}

impl_event_handlers!();
impl_event_handlers!(E1);
impl_event_handlers!(E1, E2);
impl_event_handlers!(E1, E2, E3);
impl_event_handlers!(E1, E2, E3, E4);
impl_event_handlers!(E1, E2, E3, E4, E5);
impl_event_handlers!(E1, E2, E3, E4, E5, E6);
impl_event_handlers!(E1, E2, E3, E4, E5, E6, E7);
impl_event_handlers!(E1, E2, E3, E4, E5, E6, E7, E8);

/// Para onde vão os eventos de um handler.
pub(crate) enum EventSink {
    /// Handler síncrono: roda na task do job.
    Inline(SyncFn),
    /// Handler async: o job só deixa o evento na fila; quem chama o handler é [`Delivery::run`].
    /// Sem limite de tamanho, porque um job nunca espera pelo handler.
    Queue(UnboundedSender<JobEvent>),
}

impl EventSink {
    pub(crate) fn new(handler: EventHandler) -> (Self, Option<Delivery>) {
        match handler {
            EventHandler::Sync(handler) => (Self::Inline(handler), None),
            EventHandler::Async(handler) => {
                let (sender, queue) = unbounded_channel();
                (Self::Queue(sender), Some(Delivery { handler, queue }))
            }
        }
    }

    pub(crate) fn send(&self, event: JobEvent, client: &RekkaClient) {
        match self {
            // Um pânico no handler de eventos nunca pode derrubar o worker.
            Self::Inline(handler) => {
                let _ = catch_unwind(AssertUnwindSafe(|| {
                    if let Err(e) = handler(event, &RekkaContext::for_events(client.clone())) {
                        extractor_failed(&e);
                    }
                }));
            }
            // Só falha depois de um `abort()`, quando os eventos são descartados.
            Self::Queue(queue) => {
                let _ = queue.send(event);
            }
        }
    }
}

/// Um extractor próprio pode falhar ao executar; o evento não tem para onde voltar.
fn extractor_failed(e: &RekkaError) {
    warn!(error = %e, "rekka: an extractor of the event handler failed; event dropped");
}

/// Fila de eventos de um handler async.
pub(crate) struct Delivery {
    handler: AsyncFn,
    queue: UnboundedReceiver<JobEvent>,
}

impl Delivery {
    /// Entrega os eventos ao handler, um de cada vez e na ordem em que chegaram, até os `workers`
    /// terminarem e a fila esvaziar. Com `shutdown_timeout`, desiste do que faltar quando ele
    /// estoura, contado do início do encerramento, como nos jobs.
    pub(crate) async fn run(
        self,
        client: RekkaClient,
        workers: TaskTracker,
        token: CancellationToken,
        shutdown_timeout: Option<Duration>,
    ) {
        let Self { handler, mut queue } = self;
        let cx = RekkaContext::for_events(client);
        let mut handling = false;

        let deliver = async {
            let mut stopped = std::pin::pin!(workers.wait());
            loop {
                let event = tokio::select! {
                    biased;
                    event = queue.recv() => event,
                    // Ninguém mais emite: `recv` entrega o que sobrou e depois devolve `None`.
                    _ = &mut stopped, if !queue.is_closed() => {
                        queue.close();
                        continue;
                    }
                };
                let Some(event) = event else { return };
                handling = true;
                // Um pânico (ao criar ou ao executar o future) perde só este evento.
                let handle = async {
                    let called = handler(event, &cx);
                    match called {
                        Ok(fut) => fut.await,
                        Err(e) => extractor_failed(&e),
                    }
                };
                let _ = AssertUnwindSafe(handle).catch_unwind().await;
                handling = false;
            }
        };
        let expired = async {
            token.cancelled().await;
            match shutdown_timeout {
                Some(limit) => sleep(limit).await,
                None => std::future::pending().await,
            }
            // Os workers estouram no mesmo instante: só depois deles a fila para de crescer.
            workers.wait().await;
        };

        tokio::select! {
            // `expired` primeiro: com a fila sempre cheia, `deliver` gasta todo o orçamento
            // cooperativo da task e o timer nunca completaria.
            biased;
            _ = expired => {}
            _ = deliver => return,
        }
        let lost = queue.len() + usize::from(handling);
        if lost > 0 {
            warn!(lost, "rekka: shutdown timed out before the event handler finished; events dropped");
        }
    }
}

/// De onde o evento veio.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventSource {
    Queue,
    Recursive,
    Reconcile,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum JobEventKind {
    /// A execução começou.
    Started,
    /// Concluído com sucesso.
    Succeeded,
    /// Falhou e será tentado de novo (de acordo com a `RetryPolicy`).
    Failed,
    /// Falhou e não será mais tentado (`RetryPolicy::Cancel` ou `max_attempts` atingido).
    Dead,
    /// O handler retornou `cancel()`.
    Cancelled,
    /// O handler pediu `retry_at` / `retry_after`.
    Rescheduled,
    /// O worker que executava o job parou de responder (lease expirou) e o job voltou para a fila.
    Stalled,
    /// O job foi removido (`remove`) durante a execução; o resultado foi descartado.
    Discarded,
}

/// Evento entregue ao handler registrado em `on_event`.
#[derive(Debug, Clone)]
pub struct JobEvent {
    pub(crate) source: EventSource,
    pub(crate) name: &'static str,
    pub(crate) kind: JobEventKind,
    pub(crate) task_id: Option<String>,
    pub(crate) attempt: u32,
    pub(crate) error: Option<String>,
    pub(crate) elapsed: Option<Duration>,
    pub(crate) retry_in: Option<Duration>,
    pub(crate) payload: Option<Arc<str>>,
}

impl JobEvent {
    pub(crate) fn new(source: EventSource, name: &'static str, kind: JobEventKind) -> Self {
        Self { source, name, kind, task_id: None, attempt: 0, error: None, elapsed: None, retry_in: None, payload: None }
    }

    pub fn source(&self) -> EventSource {
        self.source
    }

    /// Nome da fila (`RekkaQueue::NAME`) ou do worker recorrente.
    pub fn job_name(&self) -> &'static str {
        self.name
    }

    pub fn kind(&self) -> JobEventKind {
        self.kind
    }

    pub fn task_id(&self) -> Option<&str> {
        self.task_id.as_deref()
    }

    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    pub fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }

    /// Duração da execução (eventos finais).
    pub fn elapsed(&self) -> Option<Duration> {
        self.elapsed
    }

    /// Atraso até a próxima tentativa, quando conhecido.
    pub fn retry_in(&self) -> Option<Duration> {
        self.retry_in
    }

    /// Payload serializado (JSON) do job.
    pub fn payload(&self) -> Option<&str> {
        self.payload.as_deref()
    }

    /// Desserializa o job, se o evento pertence à fila de `T`.
    pub fn get_job<T: RekkaQueue>(&self) -> Option<T> {
        if self.source != EventSource::Queue || self.name != T::NAME {
            return None;
        }
        serde_json::from_str(self.payload.as_deref()?).ok()
    }

    pub fn is<T: RekkaQueue>(&self) -> bool {
        self.source == EventSource::Queue && self.name == T::NAME
    }

    pub fn is_started(&self) -> bool {
        self.kind == JobEventKind::Started
    }

    pub fn is_success(&self) -> bool {
        self.kind == JobEventKind::Succeeded
    }

    /// `Failed` ou `Dead`.
    pub fn is_failure(&self) -> bool {
        matches!(self.kind, JobEventKind::Failed | JobEventKind::Dead)
    }

    pub fn is_dead(&self) -> bool {
        self.kind == JobEventKind::Dead
    }

    pub fn is_cancelled(&self) -> bool {
        self.kind == JobEventKind::Cancelled
    }

    /// O job voltará a executar (`Failed`, `Rescheduled` ou `Stalled`).
    pub fn is_retry(&self) -> bool {
        matches!(self.kind, JobEventKind::Failed | JobEventKind::Rescheduled | JobEventKind::Stalled)
    }

    /// O job saiu da fila definitivamente.
    pub fn is_final(&self) -> bool {
        matches!(
            self.kind,
            JobEventKind::Succeeded | JobEventKind::Dead | JobEventKind::Cancelled | JobEventKind::Discarded
        )
    }
}
