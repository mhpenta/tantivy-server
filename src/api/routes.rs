use super::{cluster, diagnostics, document, index, search, snapshot, v1, SharedState};
use axum::routing::{delete, get, post, put};
use axum::Router;

pub(super) fn standard() -> Router<SharedState> {
    cluster_routes()
        .merge(search_routes())
        .merge(snapshot_routes())
        .merge(native_routes())
        .merge(index_routes())
        .merge(document_routes())
}

pub(super) fn long_running() -> Router<SharedState> {
    Router::new()
        .route(
            "/_snapshot/{snapshot}/_restore",
            post(snapshot::restore_snapshot),
        )
        .route("/_forcemerge", post(index::forcemerge_all))
        .route("/{index}/_forcemerge", post(index::forcemerge_index))
}

fn cluster_routes() -> Router<SharedState> {
    Router::new()
        .route("/", get(cluster::root).head(cluster::head_root))
        .route("/_live", get(cluster::live))
        .route("/_ready", get(cluster::health))
        .route("/_health", get(cluster::health))
        .route("/_metrics", get(cluster::metrics))
        .route("/_cluster/health", get(cluster::cluster_health))
        .route(
            "/_cluster/health/{index}",
            get(cluster::cluster_health_index),
        )
        .route("/_nodes", get(cluster::nodes))
        .route("/_cat/indices", get(cluster::cat_indices))
        .route("/_stats", get(cluster::stats_all))
        .route(
            "/_disk_usage",
            get(index::disk_usage_all).post(index::disk_usage_all),
        )
        // Aliases (cluster-level)
        .route("/_alias", get(index::get_aliases_all))
        .route(
            "/_aliases",
            get(index::get_aliases_all).post(index::update_aliases),
        )
        .route(
            "/_alias/{alias}",
            get(index::get_alias_by_name).head(index::head_alias_by_name),
        )
}

fn search_routes() -> Router<SharedState> {
    Router::new()
        .route(
            "/_msearch",
            get(search::msearch::all).post(search::msearch::all),
        )
        .route(
            "/{index}/_msearch",
            get(search::msearch::indexed).post(search::msearch::indexed),
        )
        .route("/_search", get(search::search_all).post(search::search_all))
        .route(
            "/_search/scroll",
            get(search::continue_scroll)
                .post(search::continue_scroll)
                .delete(search::clear_scroll),
        )
        .route(
            "/_search/scroll/{scroll_id}",
            delete(search::clear_scroll_by_id),
        )
        .route("/_count", get(search::count_all).post(search::count_all))
        .route(
            "/{index}/_search",
            get(search::search_index).post(search::search_index),
        )
        .route(
            "/{index}/_count",
            get(search::count_index).post(search::count_index),
        )
        .route(
            "/_field_caps",
            get(diagnostics::field_caps).post(diagnostics::field_caps),
        )
        .route(
            "/{index}/_field_caps",
            get(diagnostics::field_caps).post(diagnostics::field_caps),
        )
        .route(
            "/_analyze",
            get(diagnostics::analyze).post(diagnostics::analyze),
        )
        .route(
            "/{index}/_analyze",
            get(diagnostics::analyze).post(diagnostics::analyze),
        )
        .route(
            "/_validate/query",
            get(diagnostics::validate).post(diagnostics::validate),
        )
        .route(
            "/{index}/_validate/query",
            get(diagnostics::validate).post(diagnostics::validate),
        )
}

fn snapshot_routes() -> Router<SharedState> {
    Router::new()
        .route("/_snapshot", get(snapshot::list_snapshots))
        .route("/_snapshot/{snapshot}", post(snapshot::create_snapshot))
        .route(
            "/_snapshot/{snapshot}/_status",
            get(snapshot::snapshot_status),
        )
}

fn native_routes() -> Router<SharedState> {
    Router::new()
        .route("/v1/indexes", get(v1::list_indexes))
        .route(
            "/v1/indexes/{index}",
            put(v1::create_index)
                .get(v1::get_index)
                .delete(v1::delete_index),
        )
        .route("/v1/indexes/{index}/documents", post(v1::create_document))
        .route(
            "/v1/indexes/{index}/documents/{*id}",
            put(v1::put_document)
                .get(v1::get_document)
                .patch(v1::update_document)
                .delete(v1::delete_document),
        )
        .route(
            "/v1/indexes/{index}/delete_by_query",
            post(v1::delete_by_query),
        )
        .route("/v1/bulk", post(v1::bulk))
        .route("/v1/search", post(v1::search))
}

fn index_routes() -> Router<SharedState> {
    Router::new()
        .route(
            "/{index}",
            put(index::create_index)
                .get(index::get_index)
                .head(index::head_index)
                .delete(index::delete_index),
        )
        .route("/{index}/_open", post(index::open_index))
        .route("/{index}/_close", post(index::close_index))
        .route("/{index}/_refresh", post(index::refresh_index))
        .route("/{index}/_stats", get(cluster::stats_index))
        .route(
            "/{index}/_disk_usage",
            get(index::disk_usage_index).post(index::disk_usage_index),
        )
        // Index-level aliases
        .route("/{index}/_alias", get(index::get_index_aliases))
        .route("/{index}/_aliases", get(index::get_index_aliases))
        .route(
            "/{index}/_alias/{alias}",
            get(index::get_index_alias)
                .head(index::head_index_alias)
                .put(index::put_index_alias)
                .post(index::put_index_alias)
                .delete(index::delete_index_alias),
        )
        .route(
            "/{index}/_aliases/{alias}",
            get(index::get_index_alias)
                .head(index::head_index_alias)
                .put(index::put_index_alias)
                .post(index::put_index_alias)
                .delete(index::delete_index_alias),
        )
}

fn document_routes() -> Router<SharedState> {
    Router::new()
        .route("/_bulk", post(document::bulk_all).put(document::bulk_all))
        .route(
            "/{index}/_bulk",
            post(document::bulk_index).put(document::bulk_index),
        )
        .route("/{index}/_delete_by_query", post(document::delete_by_query))
        .route("/{index}/_doc", post(document::create_auto_id))
        .route(
            "/{index}/_doc/{*id}",
            put(document::put_document)
                .post(document::put_document)
                .get(document::get_document)
                .delete(document::delete_document),
        )
        .route(
            "/{index}/_create/{*id}",
            put(document::create_document).post(document::create_document),
        )
        .route("/{index}/_update/{*id}", post(document::update_document))
}
