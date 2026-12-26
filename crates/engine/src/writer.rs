use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tantivy::index::SegmentId;
use tantivy::{Index, IndexReader, IndexWriter, SegmentMeta, TantivyError};
use tokio::sync::{mpsc, oneshot};

mod mutations;
use crate::config::WriterConfig;
use crate::error::{AppError, Result};
pub use mutations::BulkAction;
pub(super) use mutations::MutationResult;
use mutations::PendingDocuments;
#[cfg(feature = "server-support")]
pub(super) use mutations::PreparedAction;

/// Effect of a completed document mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOutcome {
    /// Inserted a new document.
    Created,
    /// Replaced or modified an existing document.
    Updated,
    /// Removed an existing document.
    Deleted,
    /// A delete found no document with this ID.
    Missing,
}

/// Kind of write requested for an individual bulk item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Operation {
    /// Insert or replace a document.
    Index,
    /// Insert only if the ID is unused.
    Create,
    /// Apply a partial document.
    Update,
    /// Remove a document by ID.
    Delete,
}

/// Result of one bulk action in its original request position.
#[derive(Debug)]
pub struct BulkItem {
    /// Operation attempted.
    pub action: Operation,
    /// Target name for this action.
    pub index: Arc<str>,
    /// Requested or generated document ID.
    pub id: String,
    /// Effect of the write or the failure specific to this item.
    pub outcome: std::result::Result<WriteOutcome, Arc<AppError>>,
}

/// Which writes to include when measuring disk usage or merging segments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushPolicy {
    /// Use committed segments without requesting a commit.
    CommittedOnly,
    /// Commit pending writes and reload the reader first.
    FlushPending,
}

/// When a successful write must become visible to readers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefreshPolicy {
    /// Buffer writes until the next commit. Use [`crate::ManagedIndex::flush`]
    /// to wait for them to become searchable.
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
    /// Parse the HTTP refresh parameter, using `default` when it is missing or blank.
    ///
    /// # Errors
    /// Returns [`AppError::Invalid`] for a nonempty value other than `true`,
    /// `wait_for` or `false`. Matching ignores case and surrounding whitespace.
    pub fn from_param(param: Option<&str>, default: Self) -> Result<Self> {
        match param {
            Some(value) if !value.trim().is_empty() => value.parse(),
            _ => Ok(default),
        }
    }
}

/// Force merges include buffered writes by default, matching the HTTP API.
#[derive(Debug, Clone, Copy)]
pub struct ForceMergeOptions {
    /// Requested upper bound on the number of segments after merging.
    pub max_num_segments: Option<NonZeroUsize>,
    /// Limit work to expunging deleted documents.
    pub only_expunge_deletes: bool,
    /// Whether to publish pending changes before merging.
    pub flush: FlushPolicy,
}

impl Default for ForceMergeOptions {
    fn default() -> Self {
        Self {
            max_num_segments: None,
            only_expunge_deletes: false,
            flush: FlushPolicy::FlushPending,
        }
    }
}

impl ForceMergeOptions {
    fn merge_candidates(self, metas: &mut [SegmentMeta]) -> Vec<SegmentId> {
        let target = self.max_num_segments.map_or(1, NonZeroUsize::get);
        if metas.len() > target && (!self.only_expunge_deletes || self.max_num_segments.is_some()) {
            // If expunging too, include every segment with deletions and
            // only as many clean segments as needed to reach the cap.
            let mut count = metas.len() - target + 1;
            if self.only_expunge_deletes {
                metas.sort_by_key(|m| (m.num_deleted_docs() == 0, m.num_docs()));
                count = count.max(metas.partition_point(|m| m.num_deleted_docs() > 0));
            } else {
                metas.sort_by_key(|m| m.num_docs());
            }
            return metas[..count].iter().map(SegmentMeta::id).collect();
        }
        if self.only_expunge_deletes || (target == 1 && metas.len() == 1) {
            return metas
                .iter()
                .filter(|m| m.num_deleted_docs() > 0)
                .map(SegmentMeta::id)
                .collect();
        }
        Vec::new()
    }
}

// A concurrent merge may have removed the selected IDs in memory while its
// meta.json is still being written. In Tantivy 0.27 garbage collection runs
// on the same single-threaded segment updater as end_merge and save_metas.
// Waiting for one queued task lets that publication finish even on slow disks.
fn recheck_merge_selection(
    writer: &IndexWriter,
    selected: &[SegmentId],
    published: Vec<SegmentMeta>,
) -> tantivy::Result<Option<Vec<SegmentMeta>>> {
    let selected: HashSet<_> = selected.iter().copied().collect();
    let changed = |metas: &[SegmentMeta]| {
        metas.iter().filter(|m| selected.contains(&m.id())).count() < selected.len()
    };
    if changed(&published) {
        return Ok(Some(published));
    }
    writer.garbage_collect_files().wait()?;
    let published = writer.index().searchable_segment_metas()?;
    Ok(changed(&published).then_some(published))
}

type Job = Box<dyn FnOnce(&mut Worker) + Send>;
type Waiter = Box<dyn FnOnce(Result<()>) + Send>;

enum ActorMessage {
    Run(Job),
    Shutdown,
}

/// Only the index owner joins the worker. Requests clone just the sender.
pub(super) struct GroupCommitWriter {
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
    pub(super) fn spawn(index: &Index, reader: IndexReader, cfg: &WriterConfig) -> Result<Self> {
        let writer = index.writer_with_num_threads(cfg.num_threads(), cfg.heap_bytes())?;
        let (tx, rx) = mpsc::channel::<ActorMessage>(256);
        let commit_interval = cfg.commit_interval();
        let group_window = cfg.group_commit_window();

        // Spawn a dedicated OS thread for the blocking Tantivy IndexWriter so commits
        // never starve Tokio async worker threads.
        let worker = std::thread::Builder::new()
            .name("tantivy-writer".to_string())
            .spawn(move || run_writer_loop(writer, reader, rx, commit_interval, group_window))
            .map_err(AppError::SpawnWriter)?;

        Ok(Self {
            handle: WriterHandle { tx },
            worker,
        })
    }

    pub(super) async fn flush(&self) -> Result<()> {
        self.handle.flush().await
    }

    #[cfg(test)]
    async fn shutdown(self) -> Result<()> {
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
            if opts.flush == FlushPolicy::FlushPending && worker.dirty {
                worker.commit()?;
            }
            let mut metas = worker.writer.index().searchable_segment_metas()?;
            loop {
                let to_merge = opts.merge_candidates(&mut metas);
                if to_merge.is_empty() {
                    break;
                }
                match worker.writer.merge(&to_merge).wait() {
                    Ok(_) => break,
                    Err(err @ TantivyError::InvalidArgument(_)) => {
                        let current = worker.writer.index().searchable_segment_metas()?;
                        metas = recheck_merge_selection(&worker.writer, &to_merge, current)?
                            .ok_or(err)?;
                    }
                    Err(err) => return Err(err.into()),
                }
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

// Polling with sleeps used to add up to a full polling interval to a flush
// or a new write. Park until the next commit deadline and let the channel
// wake this thread as soon as work arrives, with no periodic idle wakeups.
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
    use tantivy::TantivyDocument;

    async fn buffer_document(actor: &GroupCommitWriter, doc: TantivyDocument) {
        actor
            .handle
            .submit(RefreshPolicy::None, move |worker| {
                worker.writer.add_document(doc)?;
                worker.dirty = true;
                Ok(())
            })
            .await
            .unwrap();
    }

    #[test]
    fn expunging_includes_all_dirty_segments_even_if_fewer_would_meet_the_cap() {
        let index = Index::create_in_ram(Schema::builder().build());
        let segment = |size| index.new_segment_meta(SegmentId::generate_random(), size);
        let mut metas = [
            segment(1),
            segment(10).with_delete_meta(1, 1),
            segment(20).with_delete_meta(1, 1),
            segment(30).with_delete_meta(1, 1),
        ];
        let dirty: Vec<_> = metas[1..].iter().map(SegmentMeta::id).collect();
        let opts = ForceMergeOptions {
            only_expunge_deletes: true,
            max_num_segments: NonZeroUsize::new(3),
            ..Default::default()
        };
        assert_eq!(opts.merge_candidates(&mut metas), dirty);
    }

    #[test]
    fn merge_conflicts_wait_for_publication_and_require_changed_ids() -> tantivy::Result<()> {
        let mut schema = Schema::builder();
        let id = schema.add_text_field("id", STRING);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        for value in ["first", "second"] {
            writer.add_document(tantivy::doc!(id => value))?;
            writer.commit()?;
        }
        let ids = index.searchable_segment_ids()?;
        let old = index.searchable_segment_metas()?;
        assert_eq!(ids.len(), 2);
        // A real invalid request must not trigger another merge attempt.
        assert!(recheck_merge_selection(&writer, &ids, old.clone())?.is_none());

        // Feed in the snapshot a concurrent reader could have seen before
        // the atomic rename, without relying on a particular filesystem delay.
        let merged = writer.merge(&ids).wait()?.unwrap();
        let fresh = recheck_merge_selection(&writer, &ids, old)?.unwrap();
        assert_eq!(fresh.len(), 1);
        assert_eq!(fresh[0].id(), merged.id());
        assert_eq!(fresh[0].num_docs(), 2);
        Ok(())
    }

    #[test]
    fn refresh_param_defaults_only_when_missing_or_blank() {
        assert!("  ".parse::<RefreshPolicy>().is_err());
        for param in [None, Some(""), Some(" \t ")] {
            for default in [RefreshPolicy::WaitFor, RefreshPolicy::None] {
                assert_eq!(RefreshPolicy::from_param(param, default).unwrap(), default);
            }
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
            for default in [RefreshPolicy::WaitFor, RefreshPolicy::None] {
                assert_eq!(
                    RefreshPolicy::from_param(Some(raw), default).unwrap(),
                    expected
                );
            }
        }
        let err = RefreshPolicy::from_param(Some(" YeS "), RefreshPolicy::WaitFor).unwrap_err();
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
            &index,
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
                buffer_document(&actor, tantivy::doc!(id => key)).await;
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
            &index,
            reader.clone(),
            &WriterConfig {
                commit_interval_ms: 60_000,
                ..Default::default()
            },
        )
        .unwrap();
        buffer_document(&actor, tantivy::doc!(id => "one")).await;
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
