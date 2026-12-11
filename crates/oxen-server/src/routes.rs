use super::controllers;

use actix_web::web;

use crate::services;

pub fn config(cfg: &mut web::ServiceConfig) {
    // Create Repository
    cfg.route("", web::post().to(controllers::repositories::create))
        // List Repositories in a Namespace
        .route(
            "/{namespace}",
            web::get().to(controllers::repositories::index),
        )
        // Get/Delete Repository
        .service(
            web::resource("/{namespace}/{repo_name}")
                .route(web::get().to(controllers::repositories::show))
                .route(web::delete().to(controllers::repositories::delete)),
        )
        // Repository Services
        .service(
            web::scope("/{namespace}/{repo_name}")
                .service(services::action())
                .service(services::branches())
                .service(services::chunk())
                .service(services::commits())
                .service(services::compare())
                .service(services::data_frames())
                .service(services::dir())
                .service(services::export())
                .service(services::file())
                .service(services::file_versions())
                .service(services::fsck())
                .service(services::import())
                .service(services::merge())
                .service(services::meta())
                .service(services::migrations())
                .service(services::prune())
                .service(services::rename())
                .service(services::revisions())
                .service(services::verify())
                .service(services::size())
                .service(services::schemas())
                .service(services::stats())
                .service(services::storage())
                .service(services::tabular())
                .service(services::transfer())
                .service(services::tree())
                .service(services::versions())
                .service(services::workspace()),
        );
}
