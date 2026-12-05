use actix_web::Scope;
use actix_web::{http::Method, web};

use crate::controllers;

pub mod chunks;

pub fn versions() -> Scope {
    web::scope("/versions")
        .route("", web::post().to(controllers::versions::batch_upload))
        .route(
            "",
            web::method(Method::from_bytes(b"QUERY").unwrap())
                .to(controllers::versions::batch_download),
        )
        .route("", web::delete().to(controllers::versions::clean))
        .route(
            "/{version_id}/metadata",
            web::get().to(controllers::versions::metadata),
        )
        // Registered ahead of the `{resource:.*}` download route below, which would otherwise
        // take this path.
        .route("/lost", web::get().to(controllers::versions::lost::list))
        .route(
            "/{version_id}/lost",
            web::post().to(controllers::versions::lost::acknowledge),
        )
        // Deprecated, with `/complete` and `/create`: clients upload in parts through `/uploads`.
        // Removal is tracked in docs/deprecations.md.
        .route(
            "/{version_id}/chunks",
            web::put().to(controllers::versions::chunks::upload),
        )
        .service(
            web::resource("/{version_id}/complete")
                // Allow larger payloads for backward compat with old clients
                // that send the full upload_results list
                .app_data(web::PayloadConfig::default().limit(20 * 1024 * 1024))
                .route(web::post().to(controllers::versions::chunks::complete)),
        )
        .route(
            "/uploads",
            web::post().to(controllers::versions::uploads::begin),
        )
        .route(
            "/uploads/{upload_id}/parts/{part_number}",
            web::put().to(controllers::versions::uploads::upload_part),
        )
        .route(
            // TODO: change the endpoint to /{version_id} for consistency and a more efficient download when client has the file hash
            // For this change, a easy mapping from file_hash to file_node is needed.
            "/{resource:.*}",
            web::get().to(controllers::versions::download),
        )
        .route(
            "/{resource:.*}",
            web::head().to(controllers::versions::download),
        )
        .route(
            "/{version_id}/create",
            web::post().to(controllers::versions::chunks::create),
        )
}
