use std::sync::Arc;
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
    Shutdown(oneshot::Sender<Result<()>>),
}

/// Async handle to an index's dedicated group-commit `IndexWriter` actor.
#[derive(Clone)]
pub struct GroupCommitWriter {
    tx: mpsc::Sender<ActorMessage>,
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
        std::thread::Builder::new()
            .name("tantivy-writer".to_string())
            .spawn(move || {
                run_writer_loop(
                    writer,
                    reader,
                    fast_field_cache,
                    rx,
                    commit_interval,
                    group_window,
                );
            })
            .map_err(|e| AppError::Internal(format!("spawn writer thread: {e}")))?;

        Ok(Self { tx })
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
        let (reply_tx, reply_rx) = oneshot::channel();
        if self.tx.send(ActorMessage::Shutdown(reply_tx)).await.is_err() {
            return Ok(());
        }
        reply_rx.await.unwrap_or(Ok(()))
    }
}

fn run_writer_loop(
    mut writer: IndexWriter,
    reader: IndexReader,
    fast_field_cache: Arc<FastFieldCache>,
    mut rx: mpsc::Receiver<ActorMessage>,
    commit_interval: Duration,
    group_window: Duration,
) {
    let mut dirty = false;
    let mut last_commit = Instant::now();
    let mut waiters: Vec<oneshot::Sender<Result<()>>> = Vec::new();

    loop {
        // Wait for the next message, or commit if dirty and commit_interval elapsed.
        let msg = if dirty {
            let remaining = commit_interval.saturating_sub(last_commit.elapsed());
            if remaining.is_zero() {
                commit_and_notify(&mut writer, &reader, &fast_field_cache, &mut waiters);
                dirty = false;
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
            if dirty {
                commit_and_notify(&mut writer, &reader, &fast_field_cache, &mut waiters);
            }
            break;
        };

        let mut need_commit = false;
        let mut shutdown_reply: Option<oneshot::Sender<Result<()>>> = None;

        process_message(
            first_msg,
            &mut writer,
            &mut dirty,
            &mut need_commit,
            &mut waiters,
            &mut shutdown_reply,
        );

        // Group-commit coalescing: if we're about to commit, drain any other queued
        // requests arriving within `group_window` so concurrent writes share one fsync.
        if need_commit && shutdown_reply.is_none() && !group_window.is_zero() {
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
                            &mut shutdown_reply,
                        );
                        if shutdown_reply.is_some() {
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
            while shutdown_reply.is_none() {
                match rx.try_recv() {
                    Ok(next) => {
                        process_message(
                            next,
                            &mut writer,
                            &mut dirty,
                            &mut need_commit,
                            &mut waiters,
                            &mut shutdown_reply,
                        );
                    }
                    Err(_) => break,
                }
            }
        }

        if need_commit || shutdown_reply.is_some() {
            if dirty || !waiters.is_empty() {
                commit_and_notify(&mut writer, &reader, &fast_field_cache, &mut waiters);
                dirty = false;
                last_commit = Instant::now();
            }
            if let Some(reply) = shutdown_reply {
                let res = writer
                    .wait_merging_threads()
                    .map_err(|e| AppError::Internal(format!("wait merging threads: {e}")));
                let _ = reply.send(res);
                break;
            }
        }
    }
}

fn process_message(
    msg: ActorMessage,
    writer: &mut IndexWriter,
    dirty: &mut bool,
    need_commit: &mut bool,
    waiters: &mut Vec<oneshot::Sender<Result<()>>>,
    shutdown_reply: &mut Option<oneshot::Sender<Result<()>>>,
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
        ActorMessage::Shutdown(reply) => {
            *shutdown_reply = Some(reply);
        }
    }
}

fn commit_and_notify(
    writer: &mut IndexWriter,
    reader: &IndexReader,
    fast_field_cache: &FastFieldCache,
    waiters: &mut Vec<oneshot::Sender<Result<()>>>,
) {
    let commit_res: Result<()> = writer
        .commit()
        .map_err(AppError::from)
        .and_then(|_| reader.reload().map_err(AppError::from));

    if commit_res.is_ok() {
        fast_field_cache.retain_segments(&reader.searcher());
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
}
