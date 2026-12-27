//! Run with `cargo bench -p tantivy-server-engine --bench search`.
mod support;

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> tantivy_server_engine::Result<()> {
    support::run(None).await
}
