use actix_web::Scope;
use actix_web::web;

use crate::controllers;

pub fn file_versions() -> Scope {
    web::scope("/file_versions").route(
        "/{path:.*}",
        web::get().to(controllers::branches::list_file_versions),
    )
}
