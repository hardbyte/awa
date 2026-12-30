//! Refuses state-changing requests that a browser sends for another website.
//!
//! The admin API has no login of its own and often listens on `localhost` or an
//! internal address, so any page an operator opens could otherwise act on jobs
//! through their browser. Without CORS headers the browser hides responses from
//! such a page, but it still sends `POST` requests that need no preflight.
//!
//! Browsers describe the origin of a request in `Sec-Fetch-Site`, or in
//! `Origin` where that is missing (plain HTTP on an internal host name).
//! Other clients send neither and are let through.

use axum::extract::Request;
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::Json;

pub(crate) async fn refuse_cross_site_writes(request: Request, next: Next) -> Response {
    let reads = matches!(
        *request.method(),
        Method::GET | Method::HEAD | Method::OPTIONS
    );
    if reads || from_same_site_or_not_a_browser(request.headers(), request.uri()) {
        return next.run(request).await;
    }
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "error": "request from another website refused: the admin API accepts changes only from its own pages and from clients that aren't browsers"
        })),
    )
        .into_response()
}

fn from_same_site_or_not_a_browser(headers: &HeaderMap, uri: &Uri) -> bool {
    if let Some(site) = headers.get("sec-fetch-site") {
        return site == "same-origin" || site == "none";
    }
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    // `Origin: null` (a sandboxed frame, for one) has no authority to compare.
    let Some((scheme, origin)) = origin.to_str().ok().and_then(|o| o.split_once("://")) else {
        return false;
    };
    // Browsers leave the default port out of `Origin`; some proxies add it to
    // the host.
    let default_port = if scheme == "https" { ":443" } else { ":80" };
    // A page can't set `X-Forwarded-Host` without a preflight, which fails, so
    // it is safe to accept from a proxy that rewrites `Host`.
    let hosts = [header::HOST.as_str(), "x-forwarded-host"];
    hosts
        .iter()
        .filter_map(|name| headers.get(*name)?.to_str().ok())
        .chain(uri.authority().map(|authority| authority.as_str()))
        .any(|host| {
            host.strip_suffix(default_port)
                .unwrap_or(host)
                .eq_ignore_ascii_case(origin)
        })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn allowed(headers: &[(&'static str, &str)]) -> bool {
        let map = headers
            .iter()
            .map(|(name, value)| {
                (
                    header::HeaderName::from_static(name),
                    value.parse().expect("header value"),
                )
            })
            .collect();
        from_same_site_or_not_a_browser(&map, &Uri::from_static("/api/queues/q/resume"))
    }

    #[test]
    fn fetch_metadata_decides_when_present() {
        let host = ("host", "awa.internal");
        assert!(allowed(&[host, ("sec-fetch-site", "same-origin")]));
        assert!(allowed(&[host, ("sec-fetch-site", "none")]));
        assert!(!allowed(&[host, ("sec-fetch-site", "cross-site")]));
        assert!(!allowed(&[host, ("sec-fetch-site", "same-site")]));
        // A dev server or proxy may rewrite `Host`.
        assert!(allowed(&[
            host,
            ("origin", "http://localhost:5173"),
            ("sec-fetch-site", "same-origin"),
        ]));
    }

    #[test]
    fn origin_decides_without_fetch_metadata() {
        let host = ("host", "awa.internal:3000");
        assert!(allowed(&[host]));
        assert!(allowed(&[host, ("origin", "http://awa.internal:3000")]));
        assert!(!allowed(&[host, ("origin", "http://awa.internal:4000")]));
        assert!(!allowed(&[host, ("origin", "https://other.example")]));
        assert!(!allowed(&[host, ("origin", "null")]));
        assert!(allowed(&[
            host,
            ("x-forwarded-host", "awa.example.com"),
            ("origin", "https://awa.example.com"),
        ]));
        let forwarded = |origin: &str, host_header: &str| {
            allowed(&[host, ("x-forwarded-host", host_header), ("origin", origin)])
        };
        assert!(forwarded("http://awa.example.com", "awa.example.com:80"));
        assert!(forwarded("https://awa.example.com", "awa.example.com:443"));
        assert!(!forwarded("http://awa.example.com", "awa.example.com:443"));
        assert!(!forwarded("http://awa.example.com", "awa.example.com:8080"));
    }
}
