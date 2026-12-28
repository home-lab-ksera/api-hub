//! ブラウザーからの要求の制限と CORS。

use super::routes;
use crate::errors::api_error::ApiError;
use crate::reply::{Reply, append_header, request_header};
use axum::http::HeaderMap;

/// ブラウザーから API を呼べる画面のオリジン。先頭は Origin のない要求に返す既定値。
const CORS_ALLOWED_ORIGINS: &[&str] = &["https://dashboard.internal.qroksera.com"];

fn allowed_origin(origin: Option<&str>) -> Option<&'static str> {
    let origin = origin?;
    CORS_ALLOWED_ORIGINS
        .iter()
        .copied()
        .find(|allowed| *allowed == origin)
}

/// ブラウザーからの読み取りも、許可した画面に限る経路か。
///
/// `/notifications` は通知の本文のプレビューや失敗理由を含むため、閲覧できる画面を dashboard に限る。
fn restricts_browser_origin(path: &str) -> bool {
    path == "/notifications" || path.starts_with("/notifications/")
}

/// ブラウザーからの更新操作を、許可した画面が使う経路だけに限定する。
/// 通知の一覧と再試行は、読み取りも含めて許可した画面からだけ使えるようにする。
///
/// api-hub に利用者認証はないため、tailnet 上の端末が開いた任意の Web ページから
/// 更新 API を呼べないようにする。ブラウザーは別オリジンへの POST に必ず `Origin` を付ける。
/// クラスタ内のクライアントはどちらのヘッダーも送らない。
pub(super) fn check_request_source(
    method: &axum::http::Method,
    path: &str,
    headers: &HeaderMap,
) -> Result<(), ApiError> {
    use axum::http::Method;
    let is_read = matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS);
    if is_read && !restricts_browser_origin(path) {
        return Ok(());
    }
    let origin = request_header(headers, "origin");
    let from_browser = origin.is_some()
        || request_header(headers, "sec-fetch-site")
            .is_some_and(|site| !site.eq_ignore_ascii_case("none"));
    if !from_browser {
        return Ok(());
    }
    if allowed_origin(origin).is_some()
        && (is_read || routes::allows_browser(method.as_str(), path))
    {
        return Ok(());
    }
    Err(ApiError::Forbidden(
        "This operation is not available from a web page".into(),
    ))
}

/// 本文がない、または `application/json` の要求か。
/// `text/plain` などの preflight 不要な形式で JSON を送り込む経路を閉じる。
pub(super) fn is_json_request(
    method: &axum::http::Method,
    body: &[u8],
    headers: &HeaderMap,
) -> bool {
    if *method != axum::http::Method::POST || body.is_empty() {
        return true;
    }
    request_header(headers, "content-type").is_some_and(|value| {
        value
            .split(';')
            .next()
            .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
    })
}

pub(super) fn apply_cors(path: &str, origin: Option<&str>, response: &mut Reply) {
    if !path.starts_with("/s3/") && path != "/notifications" && !path.starts_with("/notifications/")
    {
        return;
    }
    // 許可したオリジンからの要求にはそのオリジンを、それ以外には既定値を返す。
    // 既定値は要求元と一致しないため、ブラウザーは許可しない。
    let allow = allowed_origin(origin).unwrap_or(CORS_ALLOWED_ORIGINS[0]);
    append_header(response, "Access-Control-Allow-Origin", allow);
    append_header(
        response,
        "Access-Control-Allow-Methods",
        "GET, POST, OPTIONS",
    );
    append_header(
        response,
        "Access-Control-Allow-Headers",
        "content-type, x-request-id",
    );
    append_header(response, "Access-Control-Max-Age", "600");
    append_header(response, "Vary", "Origin");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restricts_browser_origin_only_for_notifications() {
        assert!(restricts_browser_origin("/notifications"));
        assert!(restricts_browser_origin("/notifications/1"));
        assert!(restricts_browser_origin("/notifications/1/retry"));
        assert!(!restricts_browser_origin("/notificationsx"));
        assert!(!restricts_browser_origin("/s3/preview/b/k"));
        assert!(!restricts_browser_origin("/"));
    }
}
