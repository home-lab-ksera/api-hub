//! HTTP の処理の流れ。要求ごとに1回だけ、検証・呼び出し・後処理・アクセスログを行う。

use super::endpoints::{parse_preview_bucket_and_key, route_request};
use super::guard::{apply_cors, check_request_source, is_json_request};
use super::routes::{self, Body, Endpoint, Lookup};
use crate::config::state::AppState;
use crate::errors::api_error::{ApiError, problem_details_response, reason_phrase};
use crate::handlers::s3_handler;
use crate::reply::{Reply, ReplyExt, append_header, reply, request_header};
use crate::request_id;
use axum::body::Body as AxumBody;
use axum::http::request::Parts;
use tracing::{Instrument, debug, error, info, info_span, warn};

pub(super) async fn handle_http(
    axum::extract::State(state): axum::extract::State<AppState>,
    request: axum::extract::Request,
) -> axum::response::Response {
    let (parts, body) = request.into_parts();
    let context = RequestContext::new(&parts);
    if context.is_health_check() {
        // 外形監視のヘルスチェックはアクセスログを出さない。span も作らないので閉じのログも出ない。
        return serve(&state, &parts, body, &context).await;
    }
    let span = context.span(&parts);
    async move {
        context.log_incoming();
        serve(&state, &parts, body, &context).await
    }
    .instrument(span)
    .await
}

/// 応答まで処理し、後処理とアクセスログを行う。
async fn serve(
    state: &AppState,
    parts: &Parts,
    body: AxumBody,
    context: &RequestContext,
) -> axum::response::Response {
    let start = std::time::Instant::now();
    let (mut head, stream) = dispatch(state, parts, body)
        .await
        .unwrap_or_else(|error| (error.into_response(), None));
    finish_response(&mut head, stream.is_some(), context);
    context.log_completed(head.status_code(), start.elapsed());
    match stream {
        Some(stream) => head.map(|_| stream),
        None => head.map(AxumBody::from),
    }
}

/// 要求の検証・本文の読み込み・handler の呼び出しまで。応答の後処理は呼び出し側で1回だけ行う。
/// 本文を流す応答は2つ目の値に本文 stream を返す。
async fn dispatch(
    state: &AppState,
    parts: &Parts,
    body: AxumBody,
) -> Result<(Reply, Option<AxumBody>), ApiError> {
    use axum::body::to_bytes;
    let (method, headers) = (&parts.method, &parts.headers);
    let (path, query) = (parts.uri.path(), parts.uri.query());
    check_request_source(method, path, headers)?;
    let lookup = routes::lookup(method.as_str(), path);
    if let Lookup::Found(route, param) = lookup
        && route.body == Body::Stream
    {
        return match route.endpoint {
            Endpoint::S3PutObjectStream => {
                crate::s3_upload::upload(body, &parts.uri, headers, state)
                    .await
                    .map(|r| (r, None))
            }
            Endpoint::S3Preview => {
                let (bucket, key) = parse_preview_bucket_and_key(param)?;
                let preview =
                    s3_handler::preview_object_stream(state, bucket, key, headers).await?;
                let mut head = reply(preview.status_code);
                for (name, value) in &preview.headers {
                    append_header(&mut head, name, value);
                }
                // reqwest/axumのbackpressureで全量を保持せず転送する。
                let stream = preview.body_stream.bytes_stream();
                Ok((head, Some(AxumBody::from_stream(stream))))
            }
            other => Err(ApiError::InternalServerError(format!(
                "no streaming handler for {other:?}"
            ))),
        };
    }
    let (limit, json_only) = match lookup.body() {
        Body::Json(limit) => (limit, true),
        Body::Raw(limit) => (limit, false),
        Body::Stream => unreachable!("streaming routes are handled above"),
    };
    let bytes =
        match tokio::time::timeout(std::time::Duration::from_secs(60), to_bytes(body, limit)).await
        {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(error)) => {
                use std::error::Error as _;
                let too_large = error
                    .source()
                    .is_some_and(|source| source.is::<http_body_util::LengthLimitError>());
                return Ok((
                    problem_details_response(
                        if too_large { 413 } else { 400 },
                        "Request body is incomplete or too large",
                    ),
                    None,
                ));
            }
            Err(_) => {
                return Ok((
                    problem_details_response(408, "Request body timed out"),
                    None,
                ));
            }
        };
    if json_only && !is_json_request(method, &bytes, headers) {
        return Ok((
            problem_details_response(415, "Content-Type must be application/json"),
            None,
        ));
    }
    let response = route_request(state, method.as_str(), headers, &bytes, path, query).await?;
    Ok((response, None))
}

/// すべての応答に1回だけ適用する後処理。
fn finish_response(response: &mut Reply, streamed: bool, context: &RequestContext) {
    // 本文を流す応答は上流の本文をそのまま返すため、problem details へ置き換えない。
    if !streamed {
        apply_problem_details(response);
    }
    apply_cors(&context.path, context.origin.as_deref(), response);
    append_header(response, "x-request-id", &context.request_id);
}

/// アクセスログに使う要求の属性。
struct RequestContext {
    request_id: String,
    method: String,
    path: String,
    query: Option<String>,
    user_agent: Option<String>,
    client_ip: Option<String>,
    /// CORS の応答に使う。
    origin: Option<String>,
}

impl RequestContext {
    /// 外形監視のヘルスチェック。ログが埋まるのでアクセスログを出さない。
    fn is_health_check(&self) -> bool {
        self.path == "/health" && (self.method == "GET" || self.method == "HEAD")
    }

    fn new(parts: &Parts) -> Self {
        let header = |name: &str| request_header(&parts.headers, name).map(ToString::to_string);
        Self {
            request_id: header("x-request-id").unwrap_or_else(request_id::generate_request_id),
            method: parts.method.to_string(),
            path: parts.uri.path().to_string(),
            query: parts.uri.query().map(ToString::to_string),
            user_agent: header("user-agent"),
            client_ip: header("x-forwarded-for").or_else(|| header("x-real-ip")),
            origin: header("origin"),
        }
    }

    fn span(&self, parts: &Parts) -> tracing::Span {
        let content_length = request_header(&parts.headers, "content-length")
            .and_then(|value| value.trim().parse::<usize>().ok());
        info_span!(
            "http_request",
            request_id = %self.request_id,
            method = %self.method,
            path = %self.path,
            query = ?self.query,
            version = ?parts.version,
            user_agent = ?self.user_agent,
            client_ip = ?self.client_ip,
            content_length = ?content_length,
            status = tracing::field::Empty,
            latency_ms = tracing::field::Empty,
            error = tracing::field::Empty,
        )
    }

    fn log_incoming(&self) {
        if self.is_health_check() {
            return;
        }
        info!(
            target: "http::request",
            request_id = %self.request_id,
            method = %self.method,
            path = %self.path,
            query = ?self.query,
            user_agent = ?self.user_agent,
            client_ip = ?self.client_ip,
            "Incoming request"
        );
    }

    /// 本文を流す応答では、応答ヘッダーを返すまでの時間になる。
    fn log_completed(&self, status: u16, latency: std::time::Duration) {
        if self.is_health_check() {
            return;
        }
        let latency_ms = latency.as_millis() as u64;
        let span = tracing::Span::current();
        span.record("status", status);
        span.record("latency_ms", latency_ms);
        let (request_id, method, path) = (&self.request_id, &self.method, &self.path);
        macro_rules! log {
            ($level:ident, $message:literal) => {
                $level!(
                    target: "http::response",
                    request_id = %request_id,
                    method = %method,
                    path = %path,
                    status,
                    latency_ms,
                    $message
                )
            };
        }
        match status {
            200..=299 => log!(info, "Request completed"),
            300..=399 => log!(info, "Request redirected"),
            400..=499 => log!(warn, "Client error"),
            500..=599 => {
                log!(error, "Server error");
                span.record("error", "server_error");
            }
            _ => log!(debug, "Unexpected status"),
        }
    }
}

fn apply_problem_details(response: &mut Reply) {
    let status = response.status_code();
    if !(400..=599).contains(&status) {
        return;
    }

    let is_problem_details = response
        .header_str("content-type")
        .map(|value| value.starts_with("application/problem+json"))
        .unwrap_or(false);
    if is_problem_details {
        return;
    }

    // 本文と Content-Type だけを置き換え、handler が付けた Cache-Control などは残す。
    let mut replacement = problem_details_response(status, reason_phrase(status));
    for (name, value) in response.headers() {
        if name != axum::http::header::CONTENT_TYPE && name != axum::http::header::CONTENT_LENGTH {
            replacement
                .headers_mut()
                .append(name.clone(), value.clone());
        }
    }
    *response = replacement;
}

// raw HTTP fixtureも本番と同じRouterを使う。wire処理はHyperへ任せる。
#[cfg(test)]
pub(crate) async fn handle_connection<S>(stream: S, state: AppState)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let io = hyper_util::rt::TokioIo::new(stream);
    let service = hyper_util::service::TowerToHyperService::new(super::router(state));
    let _ = hyper::server::conn::http1::Builder::new()
        .half_close(true)
        .serve_connection(io, service)
        .await;
}

/// テスト用の窓口。本文を読み込み済みの要求を本番と同じ流れで handler へ渡し、後処理をした応答を返す。
///
/// テストは shiguredo の `Request`/`Response` で要求を組み立て、結果を確かめる。
#[cfg(test)]
pub(super) async fn process_request(
    request: shiguredo_http11::Request,
    app_state: &AppState,
) -> shiguredo_http11::Response {
    use shiguredo_http11::HttpHead;

    let mut builder = axum::http::Request::builder()
        .method(request.method())
        .uri(request.uri());
    for (name, value) in request.headers() {
        builder = builder.header(name.as_str(), value.as_str());
    }
    let (parts, ()) = builder.body(()).unwrap().into_parts();
    let context = RequestContext::new(&parts);
    let (path, query) = (parts.uri.path(), parts.uri.query());
    let mut response = route_request(
        app_state,
        parts.method.as_str(),
        &parts.headers,
        request.body_bytes().unwrap_or_default(),
        path,
        query,
    )
    .await
    .unwrap_or_else(ApiError::into_response);
    finish_response(&mut response, false, &context);
    let mut converted = shiguredo_http11::Response::new(
        response.status_code(),
        reason_phrase(response.status_code()),
    )
    .unwrap();
    for (name, value) in response.headers() {
        if let Ok(value) = value.to_str() {
            let name = shiguredo_http11::HeaderName::new(name.as_str()).unwrap();
            converted.add_header(name, value).unwrap();
        }
    }
    converted.body(response.body().to_vec())
}

#[cfg(test)]
mod tests {
    use super::RequestContext;
    use axum::http::Request;

    fn is_health_check(method: &str, uri: &str) -> bool {
        let (parts, ()) = Request::builder()
            .method(method)
            .uri(uri)
            .body(())
            .unwrap()
            .into_parts();
        RequestContext::new(&parts).is_health_check()
    }

    #[test]
    fn health_check_access_log_is_suppressed() {
        assert!(is_health_check("GET", "/health"));
        assert!(is_health_check("HEAD", "/health"));
        assert!(!is_health_check("POST", "/health"));
        assert!(!is_health_check("GET", "/healthz"));
        assert!(!is_health_check("GET", "/openapi.json"));
    }
}
