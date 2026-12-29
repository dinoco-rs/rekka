use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use tracing::warn;

use crate::buffer::{Buffer, Entry};
use crate::cache::Cache;
use crate::conn::RedisConn;
use crate::context::DataMap;
use crate::error::{RekkaError, Result};
use crate::event::{EventSink, JobEvent};
use crate::job::{RekkaQueue, ToTaskId};
use crate::keys::{QueueAddr, QueueKeys};
use crate::scripts;
use crate::util::millis;
use crate::workflow::{WorkflowClient, WorkflowInfo};

pub(crate) type KeyFn<J> = Arc<dyn Fn(&J) -> String + Send + Sync>;

/// Máximo de jobs por chamada de script em operações em lote.
pub(crate) const ENQUEUE_CHUNK: usize = 256;

pub(crate) struct Shared {
    pub(crate) conn: RedisConn,
    pub(crate) prefix: Arc<str>,
    pub(crate) data: DataMap,
    /// `TypeId` do job -> `KeyFn<J>` (para gravar a key de concorrência já no enqueue).
    pub(crate) key_fns: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
    /// Workflows registrados, pelo nome da fila de entrada.
    pub(crate) workflows: HashMap<&'static str, WorkflowInfo>,
    pub(crate) on_event: Option<EventSink>,
    pub(crate) completed_ttl_ms: u64,
    /// Buffer local dos enqueues feitos com o Redis fora do ar (`None` = desligado).
    pub(crate) buffer: Option<Arc<Buffer>>,
}

impl Shared {
    #[inline]
    pub(crate) fn events_enabled(&self) -> bool {
        self.on_event.is_some()
    }

    fn key_fn<J: RekkaQueue>(&self) -> Option<&KeyFn<J>> {
        self.key_fns.get(&TypeId::of::<J>())?.downcast_ref::<KeyFn<J>>()
    }
}

/// Resultado de um enqueue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Enqueued {
    /// Job novo.
    Created,
    /// Já estava aguardando: payload e horário foram atualizados.
    Updated,
    /// Está em execução agora: a nova versão roda assim que a atual terminar
    /// (nunca em paralelo com o mesmo `task_id`).
    AfterCurrentRun,
    /// (reconcile) Já existe na fila; nada foi alterado.
    AlreadyExists,
    /// (reconcile) Concluído há pouco (dentro do `completed_ttl`); não foi recriado.
    RecentlyCompleted,
    /// O Redis estava inacessível: o job foi salvo no buffer local e é enviado, na ordem, assim
    /// que o Redis voltar. Nenhuma instância o executa antes disso.
    Buffered,
}

impl Enqueued {
    fn parse(s: &str) -> Result<Self> {
        Ok(match s {
            "created" => Self::Created,
            "updated" => Self::Updated,
            "pending" => Self::AfterCurrentRun,
            "exists" => Self::AlreadyExists,
            "completed" => Self::RecentlyCompleted,
            other => return Err(RekkaError::Protocol(format!("unknown enqueue status `{other}`"))),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Removed {
    NotFound,
    /// Estava aguardando e foi removido.
    Removed,
    /// Está em execução: termina normalmente, mas o resultado é descartado (sem retry).
    DiscardAfterRun,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    /// Na fila; `run_in` é quanto falta para ficar disponível.
    Waiting { run_in: Duration, attempts: u32 },
    Running { attempt: u32 },
    /// Aguardando outro job com a mesma key de concorrência terminar.
    Blocked { attempts: u32 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueueStats {
    /// Jobs na fila (prontos + agendados), sem contar os bloqueados por key.
    pub waiting: u64,
    /// Jobs prontos para executar agora.
    pub ready: u64,
    pub running: u64,
    /// Keys de concorrência ocupadas (ou reservadas).
    pub locked_keys: u64,
}

/// Quando um job fica disponível.
pub(crate) enum Due {
    In(Duration),
    At(DateTime<Utc>),
}

impl Due {
    pub(crate) const NOW: Self = Self::In(Duration::ZERO);

    fn encode(&self) -> String {
        match self {
            Self::In(d) => format!("+{}", millis(*d)),
            Self::At(at) => at.timestamp_millis().max(0).to_string(),
        }
    }

    /// Formato do buffer: um atraso vira um instante (relógio local), para contar a partir da
    /// chamada e não de quando o Redis voltar.
    fn buffered(&self) -> String {
        match self {
            Self::In(d) if !d.is_zero() => TimeDelta::from_std(*d)
                .ok()
                .and_then(|d| Utc::now().checked_add_signed(d))
                .map_or_else(|| self.encode(), |at| Self::At(at).encode()),
            _ => self.encode(),
        }
    }
}

/// Um job pronto para o script de enqueue.
pub(crate) struct Prepared {
    id: String,
    payload: String,
    due: Due,
    /// Key de concorrência (vazia sem `concurrency_by_key`).
    key: String,
}

impl Prepared {
    pub(crate) fn new<T: Serialize>(id: String, input: &T, due: Due, key: Option<&KeyFn<T>>) -> Result<Self> {
        if id.is_empty() {
            return Err(RekkaError::InvalidTaskId);
        }
        let payload = serde_json::to_string(input)?;
        let key = key.map(|f| f(input)).unwrap_or_default();
        Ok(Self { id, payload, due, key })
    }

    pub(crate) fn payload(&self) -> &str {
        &self.payload
    }
}

/// Envia jobs já serializados `(task_id, payload, due, key)` com o script de enqueue.
/// `mode`: `u` (upsert) ou `n` (só se não existir, usado pelo reconcile).
pub(crate) async fn send_jobs<'a>(
    conn: &mut RedisConn,
    keys: &QueueKeys,
    mode: &str,
    jobs: impl IntoIterator<Item = (&'a str, &'a str, &'a str, &'a str)>,
) -> Result<Vec<Enqueued>> {
    let mut inv = keys.invocation(&scripts::ENQUEUE_SCRIPT);
    inv.arg(mode);
    for (id, payload, due, key) in jobs {
        inv.arg(id).arg(payload).arg(due).arg(key);
    }
    let statuses: Vec<String> = inv.invoke_async(conn).await?;
    statuses.iter().map(|s| Enqueued::parse(s)).collect()
}

/// Handle leve (clonável) para manipular filas. Também é um extractor.
#[derive(Clone)]
pub struct RekkaClient {
    pub(crate) shared: Arc<Shared>,
}

impl RekkaClient {
    /// Enfileira para execução imediata (upsert pelo `task_id`). Com o Redis fora do ar, o job
    /// vai para o buffer local e o retorno é [`Enqueued::Buffered`] (o mesmo vale para
    /// `schedule`, `schedule_in` e `immediate_many`).
    pub async fn immediate<J: RekkaQueue>(&self, job: J) -> Result<Enqueued> {
        self.enqueue_one(job, Due::NOW, false).await
    }

    /// Agenda para um instante (upsert pelo `task_id`).
    pub async fn schedule<J: RekkaQueue>(&self, job: J, at: DateTime<Utc>) -> Result<Enqueued> {
        self.enqueue_one(job, Due::At(at), false).await
    }

    /// Agenda para daqui a `delay`, medido pelo relógio do Redis.
    pub async fn schedule_in<J: RekkaQueue>(&self, job: J, delay: Duration) -> Result<Enqueued> {
        self.enqueue_one(job, Due::In(delay), false).await
    }

    /// Enfileira vários jobs para execução imediata usando poucas viagens ao Redis.
    pub async fn immediate_many<J: RekkaQueue>(&self, jobs: impl IntoIterator<Item = J>) -> Result<Vec<Enqueued>> {
        self.enqueue_many(jobs.into_iter().map(|j| (j, Due::NOW)), false).await
    }

    /// Acesso aos passos do workflow cujo job de entrada é `J`, para enfileirar direto em
    /// qualquer um deles, sem passar pelos anteriores. Ver [`WorkflowClient`].
    pub fn workflow<J: RekkaQueue>(&self) -> WorkflowClient<J> {
        WorkflowClient::new(self.clone())
    }

    /// Remove um job. Se estiver executando, ele termina mas o resultado é descartado.
    pub async fn remove<J: RekkaQueue>(&self, task_id: impl ToTaskId) -> Result<Removed> {
        let keys = QueueKeys::new(&self.shared.prefix, J::NAME);
        let mut inv = keys.invocation(&scripts::REMOVE_SCRIPT);
        inv.arg(task_id.to_task_id());
        let code: i64 = inv.invoke_async(&mut self.conn()).await?;
        Ok(match code {
            0 => Removed::NotFound,
            1 => Removed::Removed,
            _ => Removed::DiscardAfterRun,
        })
    }

    pub async fn state<J: RekkaQueue>(&self, task_id: impl ToTaskId) -> Result<Option<JobState>> {
        let keys = QueueKeys::new(&self.shared.prefix, J::NAME);
        let mut inv = keys.invocation(&scripts::STATE_SCRIPT);
        inv.arg(task_id.to_task_id());
        let (state, attempts, delay): (Option<String>, u32, i64) = inv.invoke_async(&mut self.conn()).await?;
        Ok(match state.as_deref() {
            None => None,
            Some("r") => Some(JobState::Running { attempt: attempts }),
            Some("g") => Some(JobState::Blocked { attempts }),
            Some(_) => Some(JobState::Waiting { run_in: Duration::from_millis(delay.max(0) as u64), attempts }),
        })
    }

    pub async fn stats<J: RekkaQueue>(&self) -> Result<QueueStats> {
        let keys = QueueKeys::new(&self.shared.prefix, J::NAME);
        let (waiting, ready, running, locked_keys): (u64, u64, u64, u64) =
            keys.invocation(&scripts::STATS_SCRIPT).invoke_async(&mut self.conn()).await?;
        Ok(QueueStats { waiting, ready, running, locked_keys })
    }

    /// Remove a fila inteira (aguardando, agendados, bloqueados e o estado dos que estão
    /// executando — esses terminam, mas o resultado é ignorado). Retorna quantos jobs existiam.
    /// Com o job de entrada de um workflow, remove todos os passos dele.
    pub async fn purge<J: RekkaQueue>(&self) -> Result<u64> {
        crate::janitor::purge(self, J::NAME).await
    }

    /// Como [`purge`](Self::purge), pelo nome — útil para filas cujo tipo não existe mais no código.
    pub async fn purge_queue(&self, name: &str) -> Result<u64> {
        crate::janitor::purge(self, name).await
    }

    /// Cache usando a mesma conexão e o mesmo prefixo.
    pub fn cache(&self) -> Cache {
        Cache::from_parts(self.conn(), Arc::clone(&self.shared.prefix))
    }

    #[inline]
    pub(crate) fn conn(&self) -> RedisConn {
        self.shared.conn.clone()
    }

    pub(crate) fn emit(&self, event: impl FnOnce() -> JobEvent) {
        if let Some(sink) = &self.shared.on_event {
            sink.send(event(), self);
        }
    }

    async fn enqueue_one<J: RekkaQueue>(&self, job: J, due: Due, only_new: bool) -> Result<Enqueued> {
        let mut out = self.enqueue_many(std::iter::once((job, due)), only_new).await?;
        out.pop().ok_or_else(empty_reply)
    }

    async fn enqueue_many<J: RekkaQueue>(
        &self,
        jobs: impl Iterator<Item = (J, Due)>,
        only_new: bool,
    ) -> Result<Vec<Enqueued>> {
        let key_fn = self.shared.key_fn::<J>();
        let jobs = jobs.map(|(job, due)| Prepared::new(job.task_id(), &job, due, key_fn));
        self.enqueue(QueueAddr { root: J::NAME, step: 0 }, jobs, only_new).await
    }

    /// Enfileira em `addr`, em lotes; para no primeiro job inválido, sem enviar o lote dele.
    pub(crate) async fn enqueue(
        &self,
        addr: QueueAddr,
        jobs: impl Iterator<Item = Result<Prepared>>,
        only_new: bool,
    ) -> Result<Vec<Enqueued>> {
        let keys = addr.keys(&self.shared.prefix);
        let mode = if only_new { "n" } else { "u" };
        // O reconcile não usa o buffer: com o Redis fora ele falha, e roda de novo quando o Redis volta.
        let buffer = if only_new { None } else { self.shared.buffer.as_deref() };
        let mut conn = self.conn();
        let mut out = Vec::new();
        let mut jobs = jobs.peekable();

        while jobs.peek().is_some() {
            let chunk = jobs.by_ref().take(ENQUEUE_CHUNK).collect::<Result<Vec<_>>>()?;
            let entries = || {
                let entry = |job: &Prepared| Entry {
                    q: addr.root.to_owned(),
                    s: addr.step,
                    id: job.id.clone(),
                    p: job.payload.clone(),
                    due: job.due.buffered(),
                    k: job.key.clone(),
                };
                chunk.iter().map(entry).collect::<Vec<_>>()
            };
            // Ainda há jobs no buffer: este vai atrás deles, para não chegar antes ao Redis.
            if buffer.is_some_and(|b| b.append_if_pending(entries)) {
                out.extend(std::iter::repeat_n(Enqueued::Buffered, chunk.len()));
                continue;
            }
            let dues: Vec<String> = chunk.iter().map(|job| job.due.encode()).collect();
            let jobs = chunk
                .iter()
                .zip(&dues)
                .map(|(job, due)| (job.id.as_str(), job.payload.as_str(), due.as_str(), job.key.as_str()));
            match (send_jobs(&mut conn, &keys, mode, jobs).await, buffer) {
                (Ok(statuses), _) => out.extend(statuses),
                (Err(RekkaError::Redis(e)), Some(buffer)) if e.is_io_error() => {
                    if let Err(io) = buffer.append(&entries()) {
                        warn!(error = %io, "rekka: failed to write the offline buffer");
                        return Err(RekkaError::Redis(e));
                    }
                    out.extend(std::iter::repeat_n(Enqueued::Buffered, chunk.len()));
                }
                (Err(e), _) => return Err(e),
            }
        }
        Ok(out)
    }
}

pub(crate) fn empty_reply() -> RekkaError {
    RekkaError::Protocol("empty enqueue reply".into())
}

/// Extractor usado no reconcile: adiciona jobs **somente se ainda não existirem**
/// (nem tiverem sido concluídos há menos de `completed_ttl`), sem nunca duplicar
/// ou interromper um job que já está na fila ou executando.
#[derive(Clone)]
pub struct ReconcileHandler {
    pub(crate) client: RekkaClient,
}

impl ReconcileHandler {
    pub async fn add<J: RekkaQueue>(&self, job: J) -> Result<Enqueued> {
        self.client.enqueue_one(job, Due::NOW, true).await
    }

    pub async fn add_at<J: RekkaQueue>(&self, job: J, at: DateTime<Utc>) -> Result<Enqueued> {
        self.client.enqueue_one(job, Due::At(at), true).await
    }

    /// Adiciona vários jobs em lote; retorna quantos foram criados.
    pub async fn add_many<J: RekkaQueue>(&self, jobs: impl IntoIterator<Item = J>) -> Result<usize> {
        let out = self.client.enqueue_many(jobs.into_iter().map(|j| (j, Due::NOW)), true).await?;
        Ok(out.iter().filter(|s| **s == Enqueued::Created).count())
    }

    pub fn client(&self) -> &RekkaClient {
        &self.client
    }
}
