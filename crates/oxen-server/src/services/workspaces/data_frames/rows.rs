use actix_web::Scope;
use actix_web::web;

use crate::controllers;

pub fn rows() -> Scope {
    web::scope("/rows")
        .route(
            "/resource/{path:.*}",
            web::post().to(controllers::workspaces::data_frames::rows::create),
        )
        // Registered before the single-row PUT below, whose `{row_id}` would otherwise take the
        // `resource` directory at the start of a batch update's path for a row id.
        .route(
            "/resource/{path:.*}",
            web::put().to(controllers::workspaces::data_frames::rows::batch_update),
        )
        .route(
            "/{row_id}/resource/{path:.*}",
            web::put().to(controllers::workspaces::data_frames::rows::update),
        )
        .route(
            "/{row_id}/resource/{path:.*}",
            web::delete().to(controllers::workspaces::data_frames::rows::delete),
        )
        .route(
            "/{row_id}/resource/{path:.*}",
            web::get().to(controllers::workspaces::data_frames::rows::get),
        )
}
