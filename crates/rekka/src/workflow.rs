//! Workflows: uma sequência de passos em que a saída de um passo é a entrada do próximo.
//!
//! Cada passo é uma fila própria (com o próprio worker, tentativas, lease e concorrência). O fluxo
//! começa pela fila de entrada, enfileirando o job dela, ou por qualquer outro passo, com
//! [`WorkflowClient`]. Concluir um passo e enfileirar o próximo acontece num único script
//! (`ADVANCE`): o `task_id` e a key de concorrência acompanham a execução até o último passo.

use std::any::type_name;
use std::fmt::Display;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::client::{Due, Enqueued, KeyFn, Prepared, RekkaClient, empty_reply};
use crate::error::{RekkaError, Result};
use crate::handler::JobFn;
use crate::job::{RekkaExecutionResult, RekkaQueue, ToTaskId};
use crate::keys::QueueAddr;
use crate::worker::{ErasedWorker, Input, Outcome, QueueOptions, RekkaWorker, WorkerSpec};

/// Resultado de um passo de workflow. Retornar `Result<T, E>` cobre o caso comum (`Ok` passa
/// `T` adiante, `Err` aplica a [`RetryPolicy`](crate::RetryPolicy)); `StepResult` também permite
/// cancelar, reagendar ou encerrar a execução do workflow.
///
/// ```ignore
/// async fn validate(customer: Customer, handler: JobHandler) -> StepResult<Customer> {
///     if customer.email.is_empty() {
///         return handler.cancel().into(); // os próximos passos não executam
///     }
///     StepResult::Next(customer)
/// }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub enum StepResult<T> {
    /// Concluído: `T` é a entrada do próximo passo (no último passo, é descartado).
    Next(T),
    /// Mesmo efeito que num job: `Error` aplica a `RetryPolicy`, `RetryAt`/`RetryAfter` executam
    /// este passo de novo, `Cancel` encerra a execução sem retry e `Success` a encerra como
    /// concluída. Nos dois últimos casos, os próximos passos não executam.
    Outcome(RekkaExecutionResult),
}

impl<T> From<RekkaExecutionResult> for StepResult<T> {
    #[inline]
    fn from(result: RekkaExecutionResult) -> Self {
        Self::Outcome(result)
    }
}

/// Tipos que um passo de workflow pode retornar. `Output` é a entrada do próximo passo, gravada
/// no Redis como JSON.
///
/// - `Result<T, E>` com `E: Display` (`Ok(value)` vai para o próximo passo, `Err` aplica o retry)
/// - [`StepResult<T>`] e `Result<StepResult<T>, E>`
/// - `()` (o próximo passo recebe `()`)
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a valid return type for a workflow step",
    note = "return `Result<T, E>` (`Ok(value)` becomes the next step's input), `StepResult<T>`, \
            `Result<StepResult<T>, E>` or `()`, where `T: Serialize + DeserializeOwned` and `E: Display`; \
            wrap a `RekkaExecutionResult` with `.into()` to get a `StepResult`"
)]
pub trait IntoStepResult {
    type Output: Serialize + DeserializeOwned + Send + 'static;

    fn into_step_result(self) -> StepResult<Self::Output>;
}

impl IntoStepResult for () {
    type Output = ();

    #[inline]
    fn into_step_result(self) -> StepResult<()> {
        StepResult::Next(())
    }
}

impl<T: Serialize + DeserializeOwned + Send + 'static> IntoStepResult for StepResult<T> {
    type Output = T;

    #[inline]
    fn into_step_result(self) -> StepResult<T> {
        self
    }
}

impl<T: Serialize + DeserializeOwned + Send + 'static, E: Display> IntoStepResult for Result<T, E> {
    type Output = T;

    #[inline]
    fn into_step_result(self) -> StepResult<T> {
        match self {
            Ok(value) => StepResult::Next(value),
            Err(e) => StepResult::Outcome(RekkaExecutionResult::Error(format!("{e:#}"))),
        }
    }
}

impl<T: Serialize + DeserializeOwned + Send + 'static, E: Display> IntoStepResult for Result<StepResult<T>, E> {
    type Output = T;

    #[inline]
    fn into_step_result(self) -> StepResult<T> {
        match self {
            Ok(step) => step,
            Err(e) => StepResult::Outcome(RekkaExecutionResult::Error(format!("{e:#}"))),
        }
    }
}

/// Closure de [`register_workflow`](crate::QueuesBuilder::register_workflow): recebe o
/// `RekkaWorker<J>` e devolve o workflow. A saída do último passo fica num tipo associado (e não
/// num parâmetro do método), então `register_workflow::<J>` só precisa do tipo de entrada.
/// Implementado para todo `FnOnce(RekkaWorker<J>) -> Workflow<J, O>`; você nunca o implementa.
pub trait BuildWorkflow<J>: FnOnce(RekkaWorker<J>) -> Workflow<J, <Self as BuildWorkflow<J>>::Last> {
    type Last;
}

impl<J, O, F: FnOnce(RekkaWorker<J>) -> Workflow<J, O>> BuildWorkflow<J> for F {
    type Last = O;
}

/// Workflow em construção, criado com [`RekkaWorker::start_with`] no closure de
/// [`register_workflow`](crate::QueuesBuilder::register_workflow). `O` é a saída do último passo.
#[must_use]
pub struct Workflow<J, O> {
    opts: QueueOptions,
    key_fn: Option<KeyFn<J>>,
    steps: Vec<(StepInfo, StepFactory)>,
    _o: PhantomData<fn() -> O>,
}

/// Onde um passo fica, conhecido só com o workflow completo (o último passo não tem próximo).
struct Place {
    addr: QueueAddr,
    name: &'static str,
    opts: QueueOptions,
    keyed: bool,
    next: Option<QueueAddr>,
}

type StepFactory = Box<dyn FnOnce(Place) -> Box<dyn ErasedWorker> + Send>;

/// O que o processo sabe de um workflow registrado, para achar um passo pelo nome e conferir o que
/// é enfileirado direto nele.
pub(crate) struct WorkflowInfo {
    keyed: bool,
    steps: Vec<StepInfo>,
}

/// Confere se um payload é uma entrada válida de um passo.
type Accepts = fn(&str) -> serde_json::Result<()>;

struct StepInfo {
    /// O nome da função do handler, sem o módulo.
    name: &'static str,
    accepts: Accepts,
}

impl StepInfo {
    fn new<I: Input, F>() -> Self {
        Self { name: handler_name::<F>(), accepts: |payload| serde_json::from_str::<I>(payload).map(drop) }
    }
}

/// Um workflow pronto para registrar: a key de concorrência (para o enqueue do job de entrada) e
/// uma fila por passo.
pub(crate) struct WorkflowParts<J> {
    pub(crate) key_fn: Option<KeyFn<J>>,
    pub(crate) info: WorkflowInfo,
    pub(crate) workers: Vec<Box<dyn ErasedWorker>>,
}

impl<J: RekkaQueue> RekkaWorker<J> {
    /// Começa um workflow (só no closure de
    /// [`register_workflow`](crate::QueuesBuilder::register_workflow)): `f` é o primeiro passo e
    /// roda na fila de `J`, a entrada do workflow. Encadeie os próximos com
    /// [`Workflow::then`]. As opções configuradas antes valem para cada passo.
    pub fn start_with<F, M>(self, f: F) -> Workflow<J, <F::Output as IntoStepResult>::Output>
    where
        F: JobFn<J, M>,
        F::Output: IntoStepResult,
        M: 'static,
    {
        let key_fn = self.key_fn.clone();
        let first: StepFactory = Box::new(move |place| step::<J, F, M>(place, key_fn, f));
        Workflow { opts: self.opts, key_fn: self.key_fn, steps: vec![(StepInfo::new::<J, F>(), first)], _o: PhantomData }
    }
}

impl<J: RekkaQueue, O: Serialize + DeserializeOwned + Send + 'static> Workflow<J, O> {
    /// Próximo passo: `f` recebe a saída do passo anterior como job (`async fn(input: O, extractors...)`)
    /// e roda numa fila própria, `<fila de entrada>.<n>`, com o mesmo `task_id` da execução.
    pub fn then<F, M>(mut self, f: F) -> Workflow<J, <F::Output as IntoStepResult>::Output>
    where
        F: JobFn<O, M>,
        F::Output: IntoStepResult,
        M: 'static,
    {
        self.steps.push((StepInfo::new::<O, F>(), Box::new(move |place| step::<O, F, M>(place, None, f))));
        Workflow { opts: self.opts, key_fn: self.key_fn, steps: self.steps, _o: PhantomData }
    }
}

impl<J: RekkaQueue, O> Workflow<J, O> {
    pub(crate) fn into_parts(self) -> WorkflowParts<J> {
        let keyed = self.key_fn.is_some();
        let count = self.steps.len();
        let addr = |step| QueueAddr { root: J::NAME, step };
        let (steps, factories): (Vec<_>, Vec<_>) = self.steps.into_iter().unzip();
        let workers = factories
            .into_iter()
            .enumerate()
            .map(|(i, factory)| {
                let next = (i + 1 < count).then(|| addr(i + 1));
                factory(Place { addr: addr(i), name: step_name(J::NAME, i), opts: self.opts.clone(), keyed, next })
            })
            .collect();
        WorkflowParts { key_fn: self.key_fn, info: WorkflowInfo { keyed, steps }, workers }
    }
}

/// Acesso aos passos de um workflow, criado com [`Queues::workflow`](crate::Queues::workflow) ou
/// [`RekkaClient::workflow`], para enfileirar direto em qualquer passo depois do primeiro. O passo
/// executa e o workflow segue dali em diante; os passos anteriores não executam.
///
/// ```ignore
/// queues
///     .workflow::<CreateCustomer>()
///     .step("send_welcome_email") // o passo registrado com `.then(send_welcome_email)`
///     .immediate("signup:42", customer) // o `task_id` do job de entrada e a entrada do passo
///     .await?;
/// ```
///
/// O primeiro passo é a fila de `J`: enfileire um `J`, com [`RekkaClient::immediate`].
pub struct WorkflowClient<J> {
    client: RekkaClient,
    _j: PhantomData<fn() -> J>,
}

impl<J: RekkaQueue> WorkflowClient<J> {
    pub(crate) fn new(client: RekkaClient) -> Self {
        Self { client, _j: PhantomData }
    }

    /// O passo chamado `name`: o nome da função passada para o `then`, sem o módulo. O workflow
    /// precisa estar registrado neste processo; se não estiver (um processo que só produz), ou se o
    /// nome não identifica um passo só (a mesma função em dois passos, ou closures, que não têm
    /// nome), use [`step_at`](Self::step_at).
    pub fn step<I>(&self, name: &str) -> WorkflowStep<J, I> {
        self.target(Target::Name(name.to_owned()))
    }

    /// O passo na posição `position`, contada como no nome da fila dele (`<fila de entrada>.<n>`):
    /// o primeiro `then` é o 1. Funciona também num processo que não registra o workflow, mas aí
    /// nada é conferido: uma posição que não existe deixa o job numa fila que ninguém executa.
    pub fn step_at<I>(&self, position: usize) -> WorkflowStep<J, I> {
        self.target(Target::Position(position))
    }

    fn target<I>(&self, target: Target) -> WorkflowStep<J, I> {
        WorkflowStep { client: self.client.clone(), target, key_fn: None, _j: PhantomData }
    }
}

enum Target {
    Position(usize),
    Name(String),
}

/// Um passo de workflow onde enfileirar, escolhido em [`WorkflowClient`]. `I` é a entrada do passo:
/// a saída do passo anterior.
///
/// O `task_id` é o da execução, o mesmo do job de entrada. Em cada passo vale o upsert de uma fila:
/// se o `task_id` já está aguardando **neste passo**, a entrada é substituída; se está executando,
/// a nova versão roda em seguida. Uma execução com o mesmo `task_id` em outro passo não é afetada.
pub struct WorkflowStep<J, I> {
    client: RekkaClient,
    target: Target,
    key_fn: Option<KeyFn<I>>,
    _j: PhantomData<fn() -> J>,
}

impl<J: RekkaQueue, I: Serialize> WorkflowStep<J, I> {
    /// A key de concorrência das entradas enfileiradas aqui. Obrigatória se o workflow usa
    /// `concurrency_by_key`: lá a key sai do job de entrada, que este passo não recebe. Use o mesmo
    /// valor; quando a entrada não o tem, capture-o (`move |_| account_id`).
    pub fn concurrency_by_key<K, F>(mut self, key: F) -> Self
    where
        K: ToString,
        F: Fn(&I) -> K + Send + Sync + 'static,
    {
        self.key_fn = Some(Arc::new(move |input: &I| key(input).to_string()));
        self
    }

    /// Enfileira `input` neste passo para execução imediata. Com o Redis fora do ar, vai para o
    /// buffer local, como em [`RekkaClient::immediate`].
    pub async fn immediate(&self, task_id: impl ToTaskId, input: I) -> Result<Enqueued> {
        self.enqueue_one(task_id.to_task_id(), input, Due::NOW).await
    }

    /// Agenda `input` neste passo para um instante.
    pub async fn schedule(&self, task_id: impl ToTaskId, input: I, at: DateTime<Utc>) -> Result<Enqueued> {
        self.enqueue_one(task_id.to_task_id(), input, Due::At(at)).await
    }

    /// Agenda `input` neste passo para daqui a `delay`, medido pelo relógio do Redis.
    pub async fn schedule_in(&self, task_id: impl ToTaskId, input: I, delay: Duration) -> Result<Enqueued> {
        self.enqueue_one(task_id.to_task_id(), input, Due::In(delay)).await
    }

    /// Enfileira várias entradas `(task_id, input)` neste passo usando poucas viagens ao Redis.
    pub async fn immediate_many<T: ToTaskId>(
        &self,
        inputs: impl IntoIterator<Item = (T, I)>,
    ) -> Result<Vec<Enqueued>> {
        self.enqueue(inputs.into_iter().map(|(id, input)| (id.to_task_id(), input, Due::NOW))).await
    }

    async fn enqueue_one(&self, task_id: String, input: I, due: Due) -> Result<Enqueued> {
        let mut out = self.enqueue(std::iter::once((task_id, input, due))).await?;
        out.pop().ok_or_else(empty_reply)
    }

    async fn enqueue(&self, inputs: impl Iterator<Item = (String, I, Due)>) -> Result<Vec<Enqueued>> {
        let (step, accepts) = self.resolve()?;
        let jobs = inputs.map(|(id, input, due)| {
            let job = Prepared::new(id, &input, due, self.key_fn.as_ref())?;
            if let Some(accepts) = accepts {
                accepts(job.payload())?;
            }
            Ok(job)
        });
        self.client.enqueue(QueueAddr { root: J::NAME, step }, jobs, false).await
    }

    /// A posição do passo e, com o workflow registrado neste processo, a conferência da entrada.
    fn resolve(&self) -> Result<(usize, Option<Accepts>)> {
        let name = J::NAME;
        let invalid = |msg: String| Err(RekkaError::InvalidStep(msg));
        let info = self.client.shared.workflows.get(name);
        let step = match (&self.target, info) {
            (Target::Position(step), _) => *step,
            (Target::Name(_), None) => {
                return invalid(format!(
                    "workflow `{name}` is not registered in this process, so its steps are unknown; choose the step \
                     by position with `step_at`"
                ));
            }
            (Target::Name(wanted), Some(info)) => {
                let mut found = info.steps.iter().enumerate().filter(|(_, s)| s.name == wanted).map(|(i, _)| i);
                match (found.next(), found.next()) {
                    (Some(step), None) => step,
                    (None, _) => {
                        let steps: Vec<&str> = info.steps.iter().map(|s| s.name).collect();
                        return invalid(format!(
                            "workflow `{name}` has no step `{wanted}`; its steps are: {}",
                            steps.join(", ")
                        ));
                    }
                    (Some(_), Some(_)) => {
                        return invalid(format!(
                            "workflow `{name}` has more than one step `{wanted}`; choose one by position with `step_at`"
                        ));
                    }
                }
            }
        };
        if step == 0 {
            return invalid(format!("the first step of workflow `{name}` is its entry queue; enqueue the entry job"));
        }
        let Some(info) = info else { return Ok((step, None)) };
        let Some(registered) = info.steps.get(step) else {
            return invalid(format!("workflow `{name}` has no step {step}; its last step is {}", info.steps.len() - 1));
        };
        if info.keyed && self.key_fn.is_none() {
            return invalid(format!(
                "workflow `{name}` uses `concurrency_by_key`, and the key comes from the entry job; set the key of \
                 this input with `concurrency_by_key` on the step"
            ));
        }
        Ok((step, Some(registered.accepts)))
    }
}

fn step<I, F, M>(place: Place, key_fn: Option<KeyFn<I>>, f: F) -> Box<dyn ErasedWorker>
where
    I: Input,
    F: JobFn<I, M>,
    F::Output: IntoStepResult,
    M: 'static,
{
    let convert = if place.next.is_some() { step_outcome::<F::Output> } else { last_step_outcome::<F::Output> };
    Box::new(WorkerSpec {
        addr: place.addr,
        name: place.name,
        opts: place.opts,
        key_fn,
        keyed: place.keyed,
        f,
        convert,
        next: place.next,
        _m: PhantomData,
    })
}

/// O nome da função `F`, sem o módulo e sem os argumentos genéricos.
fn handler_name<F>() -> &'static str {
    let mut path = type_name::<F>();
    if path.ends_with('>') {
        let mut depth = 0;
        let generics = path.char_indices().rev().find(|(_, c)| {
            match c {
                '>' => depth += 1,
                '<' => depth -= 1,
                _ => {}
            }
            depth == 0
        });
        path = generics.map_or(path, |(start, _)| &path[..start]);
    }
    path.rsplit("::").next().unwrap_or(path)
}

/// `<entrada>.<n>`. Alocado uma vez por passo, no registro: nomes de fila são `&'static str`.
fn step_name(root: &'static str, step: usize) -> &'static str {
    match step {
        0 => root,
        step => Box::leak(format!("{root}.{step}").into_boxed_str()),
    }
}

fn step_outcome<R: IntoStepResult>(out: R) -> Outcome {
    match out.into_step_result() {
        StepResult::Next(value) => match serde_json::to_string(&value) {
            Ok(input) => Outcome::Next(input),
            Err(e) => Outcome::Result(RekkaExecutionResult::Error(format!("failed to serialize the step output: {e}"))),
        },
        StepResult::Outcome(result) => Outcome::Result(result),
    }
}

/// Último passo: a saída não vai para lugar nenhum, então nem é serializada.
fn last_step_outcome<R: IntoStepResult>(out: R) -> Outcome {
    match out.into_step_result() {
        StepResult::Next(_) => Outcome::Result(RekkaExecutionResult::Success),
        StepResult::Outcome(result) => Outcome::Result(result),
    }
}
