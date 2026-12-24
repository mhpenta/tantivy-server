use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tantivy::query::Query;
use tantivy::{Index, IndexReader, IndexWriter, TantivyDocument, Term};
use tokio::sync::{mpsc, oneshot};

mod mutations;
use crate::config::WriterConfig;
use crate::error::{AppError, Result};
pub(super) use mutations::MutationResult;
use mutations::PendingDocuments;
pub(crate) use mutations::PreparedAction;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshPolicy {
    /// Buffer in IndexWriter; committed on the background commit interval.
    None,
    /// Coalesce with concurrent writes, commit, and reload reader before returning.
    WaitFor,
}

impl FromStr for RefreshPolicy {
    type Err = AppError;

    fn from_str(raw: &str) -> Result<Self> {
        let value = raw.trim();
        if value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("wait_for") {
            Ok(Self::WaitFor)
        } else if value.eq_ignore_ascii_case("false") {
            Ok(Self::None)
        } else {
            Err(AppError::Invalid(format!(
                "invalid refresh parameter '{}'; expected true, false, or wait_for",
                value.to_ascii_lowercase()
            )))
        }
    }
}

impl RefreshPolicy {
    pub fn from_param(param: Option<&str>, default_wait: bool) -> Result<Self> {
        let default = if default_wait {
            Self::WaitFor
        } else {
            Self::None
        };
        Self::parse_or(param, default)
    }

    pub(crate) fn parse_or(param: Option<&str>, default: Self) -> Result<Self> {
        match param {
            Some(value) if !value.trim().is_empty() => value.parse(),
            _ => Ok(default),
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ForceMergeOptions {
    pub max_num_segments: Option<NonZeroUsize>,
    pub only_expunge_deletes: bool,
    pub flush: bool,
}

pub enum WriteOp {
    Upsert { id_term: Term, doc: TantivyDocument },
    Delete { id_term: Term },
    DeleteQuery { query: Box<dyn Query> },
}

type Job = Box<dyn FnOnce(&mut Worker) + Send>;
type Waiter = Box<dyn FnOnce(Result<()>) + Send>;

enum ActorMessage {
    Run(Job),
    Shutdown,
}

/// Only the index owner joins the worker. Requests clone just the sender.
pub struct GroupCommitWriter {
    pub(super) handle: WriterHandle,
    worker: JoinHandle<Result<()>>,
}

#[derive(Clone)]
pub(super) struct WriterHandle {
    tx: mpsc::Sender<ActorMessage>,
}

struct Worker {
    writer: IndexWriter,
    reader: IndexReader,
    pending: PendingDocuments,
    dirty: bool,
    waiters: Vec<Waiter>,
}

impl GroupCommitWriter {
    pub fn spawn(index: Index, reader: IndexReader, cfg: &WriterConfig) -> Result<Self> {
        let writer = index.writer_with_num_threads(cfg.num_threads(), cfg.heap_bytes())?;
        let (tx, rx) = mpsc::channel::<ActorMessage>(256);
        let commit_interval = cfg.commit_interval();
        let group_window = cfg.group_commit_window();

        // Spawn a dedicated OS thread for the blocking Tantivy IndexWriter so commits
        // never starve Tokio async worker threads.
        let worker = std::thread::Builder::new()
            .name("tantivy-writer".to_string())
            .spawn(move || run_writer_loop(writer, reader, rx, commit_interval, group_window))
            .map_err(|e| AppError::Internal(format!("spawn writer thread: {e}")))?;

        Ok(Self {
            handle: WriterHandle { tx },
            worker,
        })
    }

    pub async fn apply(&self, ops: Vec<WriteOp>, refresh: RefreshPolicy) -> Result<()> {
        self.handle
            .submit(refresh, move |worker| {
                for op in ops {
                    match op {
                        WriteOp::Upsert { id_term, doc } => {
                            worker.writer.delete_term(id_term);
                            worker.writer.add_document(doc)?;
                        }
                        WriteOp::Delete { id_term } => {
                            worker.writer.delete_term(id_term);
                        }
                        WriteOp::DeleteQuery { query } => {
                            worker.writer.delete_query(query)?;
                        }
                    }
                    worker.dirty = true;
                }
                Ok(())
            })
            .await
    }

    pub async fn flush(&self) -> Result<()> {
        self.handle.flush().await
    }

    pub async fn shutdown(self) -> Result<()> {
        tokio::task::spawn_blocking(move || self.shutdown_blocking()).await?
    }

    pub(super) fn shutdown_blocking(self) -> Result<()> {
        let sent = self.handle.tx.blocking_send(ActorMessage::Shutdown);
        self.worker
            .join()
            .map_err(|_| AppError::Internal("index writer panicked".into()))??;
        sent.map_err(|_| AppError::Internal("index writer exited before shutdown".into()))
    }
}

impl WriterHandle {
    // Run the entire read/modify/write operation on the writer thread. A
    // waiting caller receives its typed result only after the shared commit.
    async fn submit<T: Send + 'static>(
        &self,
        refresh: RefreshPolicy,
        run: impl FnOnce(&mut Worker) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = oneshot::channel();
        let job = move |worker: &mut Worker| {
            let result = run(worker);
            if refresh == RefreshPolicy::WaitFor && result.is_ok() && worker.dirty {
                worker.waiters.push(Box::new(move |commit| {
                    let _ = tx.send(commit.and(result));
                }));
            } else {
                let _ = tx.send(result);
            }
        };
        self.tx
            .send(ActorMessage::Run(Box::new(job)))
            .await
            .map_err(|_| AppError::Internal("index writer closed".into()))?;
        rx.await
            .map_err(|_| AppError::Internal("index writer dropped reply".into()))?
    }

    pub(super) async fn flush(&self) -> Result<()> {
        self.submit(RefreshPolicy::WaitFor, |_| Ok(())).await
    }

    pub(super) async fn force_merge(&self, opts: ForceMergeOptions) -> Result<()> {
        self.submit(RefreshPolicy::None, move |worker| {
            if opts.flush && worker.dirty {
                worker.commit()?;
            }
            let mut metas = worker.writer.index().searchable_segment_metas()?;
            let to_merge: Vec<_> = if opts.only_expunge_deletes && opts.max_num_segments.is_none() {
                metas
                    .into_iter()
                    .filter(|m| m.num_deleted_docs() > 0)
                    .map(|m| m.id())
                    .collect()
            } else {
                let target = opts.max_num_segments.map_or(1, NonZeroUsize::get);
                if metas.len() > target {
                    metas.sort_by_key(|m| m.num_docs());
                    let merge_count = metas.len() - target + 1;
                    metas
                        .into_iter()
                        .take(merge_count)
                        .map(|m| m.id())
                        .collect()
                } else if opts.only_expunge_deletes
                    || (target == 1 && metas.len() == 1 && metas[0].num_deleted_docs() > 0)
                {
                    metas
                        .into_iter()
                        .filter(|m| m.num_deleted_docs() > 0)
                        .map(|m| m.id())
                        .collect()
                } else {
                    Vec::new()
                }
            };

            if !to_merge.is_empty() {
                worker.writer.merge(&to_merge).wait()?;
            }
            let _ = worker.writer.garbage_collect_files().wait()?;
            worker.reader.reload()?;
            Ok(())
        })
        .await
    }
}

impl Worker {
    fn process(&mut self, msg: ActorMessage) -> bool {
        match msg {
            ActorMessage::Run(job) => {
                job(self);
                false
            }
            ActorMessage::Shutdown => true,
        }
    }

    fn commit(&mut self) -> Result<()> {
        let result = self
            .writer
            .commit()
            .and_then(|_| self.reader.reload())
            .map_err(Arc::new);
        if let Err(error) = &result {
            tracing::error!(%error, "index commit or reload failed");
        } else {
            self.dirty = false;
            self.pending.clear();
        }
        for reply in self.waiters.drain(..) {
            reply(result.clone().map_err(AppError::Tantivy));
        }
        result.map_err(AppError::Tantivy)
    }
}

// Use the channel's own wakeups with the dedicated writer thread's timer.
// An unpark racing with park leaves a token, so a notification cannot be lost.
struct WriterWake(thread::Thread);

impl Wake for WriterWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

fn run_writer_loop(
    writer: IndexWriter,
    reader: IndexReader,
    mut rx: mpsc::Receiver<ActorMessage>,
    commit_interval: Duration,
    group_window: Duration,
) -> Result<()> {
    let waker = Waker::from(Arc::new(WriterWake(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut worker = Worker {
        writer,
        reader,
        pending: PendingDocuments::default(),
        dirty: false,
        waiters: Vec::new(),
    };
    let mut last_commit = Instant::now();
    let mut group_started: Option<Instant> = None;

    loop {
        // Check elapsed time *before* receiving. A continuously ready receiver
        // can otherwise starve both the background and group commit deadlines.
        let remaining = match group_started {
            Some(start) => Some(group_window.saturating_sub(start.elapsed())),
            None if worker.dirty => Some(commit_interval.saturating_sub(last_commit.elapsed())),
            None => None,
        };
        if remaining.is_some_and(|wait| wait.is_zero()) {
            // A failed commit keeps the pending view intact for a later retry.
            let _ = worker.commit(); // Logged and sent to waiters by commit().
            last_commit = Instant::now();
            group_started = None;
            continue;
        }
        let msg = match rx.poll_recv(&mut cx) {
            Poll::Ready(Some(msg)) => msg,
            Poll::Ready(None) => break,
            Poll::Pending => {
                match remaining {
                    Some(wait) => {
                        // macOS coalesces long timers. A single 10ms park can take
                        // 12.5ms. Allow one early wake, then wait out any remainder
                        // against the original deadline. Never commit early.
                        #[cfg(target_os = "macos")]
                        let wait = {
                            let period = if group_started.is_some() {
                                group_window
                            } else {
                                commit_interval
                            };
                            if wait > period / 2 {
                                wait - wait / 5
                            } else {
                                wait
                            }
                        };
                        thread::park_timeout(wait);
                    }
                    None => thread::park(),
                }
                continue;
            }
        };
        let mut shutdown = worker.process(msg);
        if !worker.waiters.is_empty() && group_started.is_none() {
            group_started = Some(Instant::now());
            if group_window.is_zero() && !shutdown {
                // Share a commit with messages already queued, without letting
                // continuously arriving requests postpone the commit.
                for _ in 0..rx.len() {
                    let Ok(next) = rx.try_recv() else { break };
                    shutdown = worker.process(next);
                    if shutdown {
                        break;
                    }
                }
            }
        }
        if shutdown {
            break;
        }
    }

    // Explicit shutdown and last-sender disconnect use the same finalization.
    let commit = if worker.dirty {
        worker.commit()
    } else {
        Ok(())
    };
    let merges = worker.writer.wait_merging_threads().map_err(AppError::from);
    commit.and(merges)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::schema::{Schema, STRING};

    #[test]
    fn refresh_param_defaults_only_when_missing_or_blank() {
        assert!("  ".parse::<RefreshPolicy>().is_err());
        for param in [None, Some(""), Some(" \t ")] {
            assert_eq!(
                RefreshPolicy::from_param(param, true).unwrap(),
                RefreshPolicy::WaitFor
            );
            assert_eq!(
                RefreshPolicy::from_param(param, false).unwrap(),
                RefreshPolicy::None
            );
        }
    }

    #[test]
    fn explicit_refresh_values_override_both_defaults() {
        for (raw, expected) in [
            (" TrUe ", RefreshPolicy::WaitFor),
            ("WAIT_FOR", RefreshPolicy::WaitFor),
            (" false\t", RefreshPolicy::None),
        ] {
            assert_eq!(raw.parse::<RefreshPolicy>().unwrap(), expected);
            for default_wait in [true, false] {
                assert_eq!(
                    RefreshPolicy::from_param(Some(raw), default_wait).unwrap(),
                    expected
                );
            }
        }
        let err = RefreshPolicy::from_param(Some(" YeS "), true).unwrap_err();
        assert!(matches!(err, AppError::Invalid(message)
            if message == "invalid refresh parameter 'yes'; expected true, false, or wait_for"));
    }

    #[tokio::test]
    async fn shutdown_reports_an_exited_worker() {
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        let worker = std::thread::spawn(|| Ok(()));
        let writer = GroupCommitWriter {
            handle: WriterHandle { tx },
            worker,
        };
        assert!(writer.shutdown().await.is_err());
    }

    #[tokio::test]
    async fn flush_wakes_a_dirty_writer_and_publishes_before_replying() {
        let mut schema = Schema::builder();
        let id = schema.add_text_field("id", STRING);
        let index = Index::create_in_ram(schema.build());
        let reader = index.reader().unwrap();
        let actor = GroupCommitWriter::spawn(
            index,
            reader.clone(),
            &WriterConfig {
                commit_interval_ms: 60_000,
                group_commit_window_ms: 1,
                ..Default::default()
            },
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            for n in 1..=3 {
                let key = n.to_string();
                actor
                    .apply(
                        vec![WriteOp::Upsert {
                            id_term: Term::from_field_text(id, &key),
                            doc: tantivy::doc!(id => key),
                        }],
                        RefreshPolicy::None,
                    )
                    .await
                    .unwrap();
                actor.flush().await.unwrap();
                assert_eq!(reader.searcher().num_docs(), n);
            }
            actor.shutdown().await.unwrap();
        })
        .await
        .unwrap();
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
        let GroupCommitWriter { handle, worker } = actor;
        drop(handle);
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
