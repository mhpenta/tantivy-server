use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use tantivy::query::Query;
use tantivy::{Index, IndexReader, IndexWriter, TantivyDocument, Term};
use tokio::sync::{mpsc, oneshot};

use crate::config::WriterConfig;
use crate::engine::fast_field_cache::FastFieldCache;
use crate::error::{AppError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshPolicy {
    /// Buffer in IndexWriter; committed on the background commit interval.
    None,
    /// Coalesce with concurrent writes, commit, and reload reader before returning.
    WaitFor,
}

impl RefreshPolicy {
    pub fn from_param(param: Option<&str>, default_wait: bool) -> Result<Self> {
        match param.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") => {
                if default_wait {
                    Ok(RefreshPolicy::WaitFor)
                } else {
                    Ok(RefreshPolicy::None)
                }
            }
            Some("true") | Some("wait_for") => Ok(RefreshPolicy::WaitFor),
            Some("false") => Ok(RefreshPolicy::None),
            Some(other) => Err(AppError::Invalid(format!(
                "invalid refresh parameter '{other}'; expected true, false, or wait_for"
            ))),
        }
    }
}

pub enum WriteOp {
    Upsert {
        id_term: Term,
        doc: TantivyDocument,
    },
    Delete {
        id_term: Term,
    },
    DeleteQuery {
        query: Box<dyn Query>,
    },
}

struct WriteBatchRequest {
    ops: Vec<WriteOp>,
    refresh: RefreshPolicy,
    reply: oneshot::Sender<Result<()>>,
}

enum ActorMessage {
    Write(WriteBatchRequest),
    Flush(oneshot::Sender<Result<()>>),
    Shutdown,
}

/// Async handle to an index's dedicated group-commit `IndexWriter` actor.
#[derive(Clone)]
pub struct GroupCommitWriter {
    tx: mpsc::Sender<ActorMessage>,
    worker: Arc<Mutex<Option<JoinHandle<Result<()>>>>>,
}

impl GroupCommitWriter {
    pub fn spawn(
        index: Index,
        reader: IndexReader,
        fast_field_cache: Arc<FastFieldCache>,
        cfg: &WriterConfig,
    ) -> Result<Self> {
        let writer = index.writer_with_num_threads(cfg.num_threads(), cfg.heap_bytes())?;
        let (tx, rx) = mpsc::channel::<ActorMessage>(256);
        let commit_interval = cfg.commit_interval();
        let group_window = cfg.group_commit_window();

        // Spawn a dedicated OS thread for the blocking Tantivy IndexWriter so commits
        // never starve Tokio async worker threads.
        let worker = std::thread::Builder::new()
            .name("tantivy-writer".to_string())
            .spawn(move || {
                run_writer_loop(
                    writer,
                    reader,
                    fast_field_cache,
                    rx,
                    commit_interval,
                    group_window,
                )
            })
            .map_err(|e| AppError::Internal(format!("spawn writer thread: {e}")))?;

        Ok(Self {
            tx,
            worker: Arc::new(Mutex::new(Some(worker))),
        })
    }

    pub async fn apply(&self, ops: Vec<WriteOp>, refresh: RefreshPolicy) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(ActorMessage::Write(WriteBatchRequest {
                ops,
                refresh,
                reply: reply_tx,
            }))
            .await
            .map_err(|_| AppError::Internal("index writer closed".into()))?;
        reply_rx
            .await
            .map_err(|_| AppError::Internal("index writer dropped reply".into()))?
    }

    pub async fn flush(&self) -> Result<()> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(ActorMessage::Flush(reply_tx))
            .await
            .map_err(|_| AppError::Internal("index writer closed".into()))?;
        reply_rx
            .await
            .map_err(|_| AppError::Internal("index writer dropped flush reply".into()))?
    }

    pub async fn shutdown(&self) -> Result<()> {
        let writer = self.clone();
        tokio::task::spawn_blocking(move || writer.shutdown_blocking())
            .await
            .map_err(|e| AppError::Internal(format!("writer shutdown failed: {e}")))?
    }

    pub(super) fn shutdown_blocking(&self) -> Result<()> {
        // Joining is the shutdown acknowledgement. A closed channel or worker
        // panic must not be mistaken for a successful final commit.
        let mut guard = self
            .worker
            .lock()
            .map_err(|_| AppError::Internal("writer shutdown lock poisoned".into()))?;
        let Some(worker) = guard.take() else {
            return Ok(());
        };
        let sent = self.tx.blocking_send(ActorMessage::Shutdown);
        worker
            .join()
            .map_err(|_| AppError::Internal("index writer panicked".into()))??;
        sent.map_err(|_| AppError::Internal("index writer exited before shutdown".into()))
    }
}

fn run_writer_loop(
    mut writer: IndexWriter,
    reader: IndexReader,
    fast_field_cache: Arc<FastFieldCache>,
    mut rx: mpsc::Receiver<ActorMessage>,
    commit_interval: Duration,
    group_window: Duration,
) -> Result<()> {
    let mut dirty = false;
    let mut last_commit = Instant::now();
    let mut waiters: Vec<oneshot::Sender<Result<()>>> = Vec::new();

    loop {
        // Wait for the next message, or commit if dirty and commit_interval elapsed.
        let msg = if dirty {
            let remaining = commit_interval.saturating_sub(last_commit.elapsed());
            if remaining.is_zero() {
                dirty = commit_and_notify(&mut writer, &reader, &fast_field_cache, &mut waiters)
                    .is_err();
                last_commit = Instant::now();
                continue;
            }
            match rx.try_recv() {
                Ok(m) => Some(m),
                Err(mpsc::error::TryRecvError::Disconnected) => None,
                Err(mpsc::error::TryRecvError::Empty) => {
                    std::thread::sleep(remaining.min(Duration::from_millis(20)));
                    continue;
                }
            }
        } else {
            rx.blocking_recv()
        };

        let Some(first_msg) = msg else {
            break;
        };

        let mut need_commit = false;
        let mut shutdown = false;

        process_message(
            first_msg,
            &mut writer,
            &mut dirty,
            &mut need_commit,
            &mut waiters,
            &mut shutdown,
        );

        // Group-commit coalescing: if we're about to commit, drain any other queued
        // requests arriving within `group_window` so concurrent writes share one fsync.
        if need_commit && !shutdown && !group_window.is_zero() {
            let deadline = Instant::now() + group_window;
            loop {
                match rx.try_recv() {
                    Ok(next) => {
                        process_message(
                            next,
                            &mut writer,
                            &mut dirty,
                            &mut need_commit,
                            &mut waiters,
                            &mut shutdown,
                        );
                        if shutdown {
                            break;
                        }
                    }
                    Err(mpsc::error::TryRecvError::Empty) => {
                        if Instant::now() >= deadline {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(mpsc::error::TryRecvError::Disconnected) => break,
                }
            }
        } else {
            // Drain immediately available messages without sleeping.
            while !shutdown {
                match rx.try_recv() {
                    Ok(next) => {
                        process_message(
                            next,
                            &mut writer,
                            &mut dirty,
                            &mut need_commit,
                            &mut waiters,
                            &mut shutdown,
                        );
                    }
                    Err(_) => break,
                }
            }
        }

        if shutdown {
            break;
        }
        if need_commit {
            dirty =
                commit_and_notify(&mut writer, &reader, &fast_field_cache, &mut waiters).is_err();
            last_commit = Instant::now();
        }
    }

    // Explicit shutdown and last-sender disconnect use the same finalization.
    let commit = if dirty || !waiters.is_empty() {
        commit_and_notify(&mut writer, &reader, &fast_field_cache, &mut waiters)
    } else {
        Ok(())
    };
    let merges = writer.wait_merging_threads().map_err(AppError::from);
    commit.and(merges)
}

fn process_message(
    msg: ActorMessage,
    writer: &mut IndexWriter,
    dirty: &mut bool,
    need_commit: &mut bool,
    waiters: &mut Vec<oneshot::Sender<Result<()>>>,
    shutdown: &mut bool,
) {
    match msg {
        ActorMessage::Write(req) => {
            let mut op_err: Option<AppError> = None;
            for op in req.ops {
                match op {
                    WriteOp::Upsert { id_term, doc } => {
                        writer.delete_term(id_term);
                        if let Err(e) = writer.add_document(doc) {
                            op_err = Some(AppError::from(e));
                            break;
                        }
                        *dirty = true;
                    }
                    WriteOp::Delete { id_term } => {
                        writer.delete_term(id_term);
                        *dirty = true;
                    }
                    WriteOp::DeleteQuery { query } => {
                        if let Err(e) = writer.delete_query(query) {
                            op_err = Some(AppError::from(e));
                            break;
                        }
                        *dirty = true;
                    }
                }
            }
            if let Some(err) = op_err {
                let _ = req.reply.send(Err(err));
                return;
            }
            match req.refresh {
                RefreshPolicy::WaitFor => {
                    *need_commit = true;
                    waiters.push(req.reply);
                }
                RefreshPolicy::None => {
                    let _ = req.reply.send(Ok(()));
                }
            }
        }
        ActorMessage::Flush(reply) => {
            *need_commit = true;
            waiters.push(reply);
        }
        ActorMessage::Shutdown => *shutdown = true,
    }
}

fn commit_and_notify(
    writer: &mut IndexWriter,
    reader: &IndexReader,
    fast_field_cache: &FastFieldCache,
    waiters: &mut Vec<oneshot::Sender<Result<()>>>,
) -> Result<()> {
    let commit_res: Result<()> = writer
        .commit()
        .map_err(AppError::from)
        .and_then(|_| reader.reload().map_err(AppError::from));

    if commit_res.is_ok() {
        fast_field_cache.retain_segments(&reader.searcher());
    } else if let Err(ref error) = commit_res {
        tracing::error!(%error, "index commit or reload failed");
    }

    for reply in waiters.drain(..) {
        match &commit_res {
            Ok(()) => {
                let _ = reply.send(Ok(()));
            }
            Err(e) => {
                let _ = reply.send(Err(AppError::Internal(e.to_string())));
            }
        }
    }
    commit_res
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::schema::{Schema, STRING};

    #[tokio::test]
    async fn shutdown_reports_an_exited_worker() {
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        let worker = std::thread::spawn(|| Ok(()));
        let writer = GroupCommitWriter {
            tx,
            worker: Arc::new(Mutex::new(Some(worker))),
        };
        assert!(writer.shutdown().await.is_err());
    }

    #[tokio::test]
    async fn last_sender_disconnect_commits_buffered_writes_and_releases_writer() {
        let mut schema = Schema::builder();
        let id = schema.add_text_field("id", STRING);
        let index = Index::create_in_ram(schema.build());
        let reader = index.reader().unwrap();
        let actor = GroupCommitWriter::spawn(
            index.clone(),
            reader.clone(),
            Arc::new(FastFieldCache::new()),
            &WriterConfig {
                commit_interval_ms: 60_000,
                ..Default::default()
            },
        )
        .unwrap();
        actor
            .apply(
                vec![WriteOp::Upsert {
                    id_term: Term::from_field_text(id, "one"),
                    doc: tantivy::doc!(id => "one"),
                }],
                RefreshPolicy::None,
            )
            .await
            .unwrap();
        let worker = actor.worker.lock().unwrap().take().unwrap();
        drop(actor);
        tokio::task::spawn_blocking(move || worker.join().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reader.searcher().num_docs(), 1);
        let writer = index
            .writer_with_num_threads::<TantivyDocument>(1, 32_000_000)
            .unwrap();
        writer.wait_merging_threads().unwrap();
    }
}
