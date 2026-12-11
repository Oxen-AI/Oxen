use actix_web::Scope;
use actix_web::guard::GuardContext;
use actix_web::web;
use url::form_urlencoded;

use crate::controllers;

/// Whether a request carries a `column` query parameter.
fn names_column_in_query(ctx: &GuardContext) -> bool {
    let query = ctx.head().uri.query().unwrap_or_default();
    form_urlencoded::parse(query.as_bytes()).any(|(key, _)| key == "column")
}

pub fn columns() -> Scope {
    web::scope("/columns")
        .route(
            "/resource/{path:.*}",
            web::post().to(controllers::workspaces::data_frames::columns::create),
        )
        // A request with no `column` query parameter goes on to the column routes below, where an
        // old client's change to a column named `resource` belongs until 0.72.0 removes them
        // (docs/deprecations.md).
        .route(
            "/resource/{path:.*}",
            web::delete()
                .guard(names_column_in_query)
                .to(controllers::workspaces::data_frames::columns::delete_column),
        )
        .route(
            "/resource/{path:.*}",
            web::put()
                .guard(names_column_in_query)
                .to(controllers::workspaces::data_frames::columns::update_column),
        )
        .route(
            "/schema/metadata/{path:.*}",
            web::post().to(controllers::workspaces::data_frames::columns::add_column_metadata),
        )
        .route(
            "{column_name:.*}/resource/{path:.*}",
            web::delete().to(controllers::workspaces::data_frames::columns::delete),
        )
        .route(
            "{column_name:.*}/resource/{path:.*}",
            web::put().to(controllers::workspaces::data_frames::columns::update),
        )
}
