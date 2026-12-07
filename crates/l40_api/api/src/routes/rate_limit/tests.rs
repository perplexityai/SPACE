use axum::http::Method;

use super::{OTHER_ROUTE, route_name};
use crate::metrics::sandbox::api::SandboxApiSurface;

#[test]
fn routes_are_named_by_surface_and_operation_under_every_mount() {
    for (method, path, name, surface) in [
        (
            Method::POST,
            "/sandboxes/abc/connect",
            "ecw.connect",
            SandboxApiSurface::Ecw,
        ),
        (
            Method::POST,
            "/v2/sandboxes/abc/connect",
            "ecw.connect",
            SandboxApiSurface::Ecw,
        ),
        (
            Method::POST,
            "/e2b/api/v2/sandboxes/abc/connect",
            "ecw.connect",
            SandboxApiSurface::Ecw,
        ),
        (
            Method::POST,
            "/sandboxes/abc/resume",
            "ecw.resume",
            SandboxApiSurface::Ecw,
        ),
        (
            Method::POST,
            "/v2/sandboxes",
            "ecw.create",
            SandboxApiSurface::Ecw,
        ),
        (
            Method::GET,
            "/sandboxes/abc",
            "ecw.get",
            SandboxApiSurface::Ecw,
        ),
        (
            Method::POST,
            "/v1/sandboxes",
            "native.create",
            SandboxApiSurface::Native,
        ),
        (
            Method::POST,
            "/api/v1/sandboxes",
            "native.create",
            SandboxApiSurface::Native,
        ),
        (
            Method::GET,
            "/v1/sandboxes/abc",
            "native.get",
            SandboxApiSurface::Native,
        ),
    ] {
        assert_eq!(
            route_name(&method, path),
            (name.to_string(), surface),
            "{method} {path}"
        );
    }
}

#[test]
fn unnamed_routes_are_other_with_the_surface_of_their_mount() {
    for (method, path, surface) in [
        (Method::GET, "/v1/templates", SandboxApiSurface::Native),
        (Method::GET, "/api/v1/templates", SandboxApiSurface::Native),
        (Method::GET, "/templates", SandboxApiSurface::Ecw),
        (
            Method::POST,
            "/e2b/api/v3/templates",
            SandboxApiSurface::Ecw,
        ),
        (Method::GET, "/openapi.json", SandboxApiSurface::Ecw),
    ] {
        assert_eq!(
            route_name(&method, path),
            (OTHER_ROUTE.to_string(), surface),
            "{method} {path}"
        );
    }
}
