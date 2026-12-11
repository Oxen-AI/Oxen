use actix_web::Scope;
use actix_web::web;

use crate::controllers;

pub fn compare() -> Scope {
    // Replaced by `/dir_entries`, and removed in 0.72.0 (docs/deprecations.md)
    #[allow(deprecated)]
    let dir_entries = web::get().to(controllers::diff::dir_entries);
    web::scope("/compare")
        .route(
            "/commits/{base_head:.*}",
            web::get().to(controllers::diff::commits),
        )
        .route(
            "/dir_tree/{base_head:.*}",
            web::get().to(controllers::diff::dir_tree),
        )
        .route("/entries/{base_head:.*}/dir/{dir:.*}", dir_entries)
        .route(
            "/dir_entries/{base_head:.*}",
            web::get().to(controllers::diff::list_dir_entries),
        )
        .route(
            "/entries/{base_head:.*}",
            web::get().to(controllers::diff::entries),
        )
        .route(
            "/file/{base_head:.*}",
            web::get().to(controllers::diff::file),
        )
        .route(
            "/data_frames/{compare_id}/{path}/{base_head:.*}",
            web::get().to(controllers::diff::get_derived_df),
        )
        .route(
            "/data_frames/{compare_id}",
            web::post().to(controllers::diff::get_df_diff),
        )
        .route(
            "/data_frames/{compare_id}",
            web::put().to(controllers::diff::update_df_diff),
        )
        .route(
            "/data_frames",
            web::post().to(controllers::diff::create_df_diff),
        )
        .route(
            "/data_frames/{compare_id}",
            web::delete().to(controllers::diff::delete_df_diff),
        )
}
