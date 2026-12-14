use actix_web::Scope;
use actix_web::web;

use crate::controllers;

pub fn branches() -> Scope {
    // Replaced by `/file_versions`, and removed in 0.72.0 (docs/deprecations.md)
    #[allow(deprecated)]
    let list_entry_versions = web::get().to(controllers::branches::list_entry_versions);
    web::scope("/branches")
        .route("", web::get().to(controllers::branches::index))
        .route("", web::post().to(controllers::branches::create))
        .route("/{branch_name:.*}/versions/{path:.*}", list_entry_versions)
        .route(
            "/{branch_name:.*}",
            web::get().to(controllers::branches::show),
        )
        .route(
            "/{branch_name:.*}",
            web::delete().to(controllers::branches::delete),
        )
        .route(
            "/{branch_name:.*}",
            web::put().to(controllers::branches::update),
        )
}
