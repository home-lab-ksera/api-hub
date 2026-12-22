use super::process_request;
use crate::config::{settings::Settings, state::AppState};
use crate::testing::{BodyBytesExt, assert_golden};
use shiguredo_http11::{Request, Response};
use tokio::{
    io::AsyncWriteExt,
    net::TcpListener,
    task::JoinHandle,
    time::{Duration, timeout},
};

async fn upstream(replies: Vec<(u16, &'static str)>) -> (AppState, JoinHandle<Vec<Request>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        timeout(Duration::from_secs(5), async move {
            let mut requests = Vec::new();
            for (status, body) in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = crate::testing::read_request(&mut socket).await.unwrap();
                requests.push(request);
                let response = format!("HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                socket.write_all(response.as_bytes()).await.unwrap();
            }
            requests
        }).await.unwrap()
    });
    let state = AppState {
        database: None,
        client: crate::http_client::new(),
        settings: Settings::for_test(&endpoint),
    };
    (state, task)
}

async fn post(state: &AppState, path: &str, body: &str) -> Response {
    timeout(
        Duration::from_secs(5),
        process_request(
            Request::new("POST", path)
                .unwrap()
                .body(body.as_bytes().to_vec()),
            state,
        ),
    )
    .await
    .unwrap()
}

fn string_member(body: &[u8], name: &str) -> String {
    let json = nojson::RawJson::parse(std::str::from_utf8(body).unwrap()).unwrap();
    String::try_from(json.value().to_member(name).unwrap().required().unwrap()).unwrap()
}

#[tokio::test]
async fn browser_signing_is_scoped_and_uses_external_host() {
    let (mut state, task) = upstream(vec![]).await;
    state.settings.s3_browser_endpoint = Some("https://s3.internal.example".into());
    for (bucket, key) in [
        ("pdfs", "hitomi/20261024/001.pdf"),
        ("pdfs", "hitomi/20261024/001_prev.jpg"),
        ("pdfs", "videos/20261024/source/001.mp4"),
        ("pdfs-saved", "hitomi/20261024/001.pdf"),
        ("pdfs-saved", "videos/20261024/source/001.mp4"),
        ("pdfs", "uploads/0123abcd.pdf"),
        ("pdfs", "uploads/0123abcd_prev.jpg"),
        ("pdfs", "uploads/0123abcd.mp4"),
        ("pdfs-saved", "uploads/0123abcd.pdf"),
        ("pdfs-saved", "uploads/0123abcd_prev.jpg"),
        ("pdfs-saved", "uploads/0123abcd.mp4"),
        (
            "home-camera-recordings",
            "camera/2026/10/30/1793314800-session.mp4",
        ),
    ] {
        let body = nojson::object(|f| {
            f.member("bucket", bucket)?;
            f.member("key", key)?;
            f.member("expires_in_secs", 604800)
        })
        .to_string();
        let response = post(&state, "/s3/browser_get_object", &body).await;
        assert_eq!(response.status_code(), 200);
        assert_eq!(response.get_header("cache-control"), Some("no-store"));
        let url = url::Url::parse(&string_member(response.body_slice(), "url")).unwrap();
        assert_eq!(url.host_str(), Some("s3.internal.example"));
        assert_eq!(
            url.query_pairs()
                .find(|(k, _)| k == "X-Amz-Expires")
                .unwrap()
                .1,
            "900"
        );
        assert_eq!(
            url.query_pairs()
                .find(|(k, _)| k == "X-Amz-SignedHeaders")
                .unwrap()
                .1,
            "host"
        );
    }
    for (bucket, key) in [
        ("home-camera-recordings", "camera/2026/10/30/manifest.json"),
        ("home-camera-recordings", "camera/2026/10/30/../secret.mp4"),
        ("home-camera-recordings", "camera/a.mp4"),
        ("home-camera-recordings", "/2026/10/30/a.mp4"),
        ("home-camera-recordings", "camera/2026/10/30/nested/a.mp4"),
        ("home-camera-recordings", "camera/2026/10/30/x.mp4/a.mp4"),
        ("home-camera-recordings", "camera/26/10/30/a.mp4"),
        ("private", "camera/2026/10/30/1793314800-session.mp4"),
        ("private", "hitomi/test.pdf"),
        ("pdfs", "backup/test.pdf"),
        ("pdfs", "hitomi/../private.pdf"),
        ("pdfs", "videos/a.txt"),
        ("pdfs-saved", "backup/test.pdf"),
        ("pdfs", "uploads/0123abcd.txt"),
        ("pdfs", "uploads/../hitomi/a.pdf"),
        ("pdfs-saved", "uploads/0123abcd.txt"),
        ("pdfs-saved", "uploads/../uploads/a.mp4"),
    ] {
        let body = nojson::object(|f| {
            f.member("bucket", bucket)?;
            f.member("key", key)
        })
        .to_string();
        assert_eq!(
            post(&state, "/s3/browser_get_object", &body)
                .await
                .status_code(),
            400
        );
    }
    state.settings.s3_browser_endpoint = None;
    assert_eq!(
        post(
            &state,
            "/s3/browser_get_object",
            r#"{"bucket":"pdfs","key":"hitomi/test.pdf"}"#
        )
        .await
        .status_code(),
        503
    );
    task.await.unwrap();
}

#[tokio::test]
async fn list_objects_forwards_opaque_token_to_s3() {
    let (state, task) = upstream(vec![
        (200, "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>a+/=</NextContinuationToken><Contents><Key>first.pdf</Key></Contents></ListBucketResult>"),
        (200, "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>second.pdf</Key></Contents></ListBucketResult>"),
    ]).await;
    let first = post(
        &state,
        "/s3/list_objects_v2",
        r#"{"bucket":"pdfs","max_keys":100}"#,
    )
    .await;
    assert_eq!(first.status_code(), 200);
    assert_eq!(
        string_member(first.body_slice(), "next_continuation_token"),
        "a+/="
    );
    let second = post(
        &state,
        "/s3/list_objects_v2",
        r#"{"bucket":"pdfs","max_keys":100,"continuation_token":"a+/=","start_after":"ignored"}"#,
    )
    .await;
    assert_eq!(second.status_code(), 200);
    assert!(
        std::str::from_utf8(second.body_slice())
            .unwrap()
            .contains("second.pdf")
    );
    let requests = task.await.unwrap();
    assert!(!requests[0].uri().contains("continuation-token="));
    assert!(requests[1].uri().contains("continuation-token=a%2B%2F%3D"));
    assert!(!requests[1].uri().contains("start-after="));
}

#[tokio::test]
async fn slack_forwards_threads_blocks_and_updates() {
    let (state, task) = upstream(vec![(200, r#"{"ok":true,"ts":"123.456"}"#); 3]).await;
    let plain = post(
        &state,
        "/slack/message",
        r#"{"channel":"C1","text":"hello"}"#,
    )
    .await;
    assert_eq!(plain.status_code(), 200);
    let envelope =
        nojson::RawJson::parse(std::str::from_utf8(plain.body_slice()).unwrap()).unwrap();
    let slack_json = String::try_from(envelope.value()).unwrap();
    assert_eq!(string_member(slack_json.as_bytes(), "ts"), "123.456");
    let body = r#"{"channel":"C1","text":"fallback","thread_ts":"123.456","blocks":[{"type":"section","text":{"type":"mrkdwn","text":"*Done*"}}]}"#;
    assert_eq!(
        post(&state, "/slack/message", body).await.status_code(),
        200
    );
    assert_eq!(
        post(
            &state,
            "/slack/message/update",
            r#"{"channel":"C1","text":"done","ts":"123.456","blocks":[]}"#
        )
        .await
        .status_code(),
        200
    );
    let requests = task.await.unwrap();
    assert_eq!(requests[1].uri(), "/chat.postMessage");
    assert_eq!(
        string_member(requests[1].body_slice(), "thread_ts"),
        "123.456"
    );
    assert!(
        std::str::from_utf8(requests[1].body_slice())
            .unwrap()
            .contains("*Done*")
    );
    assert_eq!(requests[2].uri(), "/chat.update");
    assert_eq!(string_member(requests[2].body_slice(), "ts"), "123.456");
    assert_eq!(
        requests[0].get_header("authorization"),
        Some("Bearer test-token")
    );
}

#[tokio::test]
async fn copy_encodes_source_and_rejects_embedded_s3_error() {
    let (state, task) = upstream(vec![
        (
            200,
            "<CopyObjectResult><ETag>&quot;copy&quot;</ETag></CopyObjectResult>",
        ),
        (
            200,
            "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>",
        ),
    ])
    .await;
    let body = r#"{"bucket":"dest","key":"copy.txt","source_bucket":"source","source_key":"dir/日本 +%?#.txt","source_version_id":"a+/="}"#;
    let result = post(&state, "/s3/copy_object", body).await;
    assert_eq!(result.status_code(), 200);
    assert_eq!(string_member(result.body_slice(), "e_tag"), "\"copy\"");
    assert_eq!(
        post(&state, "/s3/copy_object", body).await.status_code(),
        500
    );
    let requests = task.await.unwrap();
    assert_eq!(requests[0].method(), "PUT");
    assert_eq!(requests[0].uri(), "/dest/copy.txt");
    assert_eq!(
        requests[0].get_header("x-amz-copy-source"),
        Some("/source/dir/%E6%97%A5%E6%9C%AC%20%2B%25%3F%23.txt?versionId=a%2B%2F%3D")
    );
    assert!(
        requests[0]
            .get_header("authorization")
            .unwrap()
            .starts_with("AWS4-HMAC-SHA256")
    );
}

#[tokio::test]
async fn tags_round_trip_and_delete_with_version() {
    let (state, task) = upstream(vec![
        (200, ""),
        (200, "<Tagging><TagSet><Tag><Key>project</Key><Value>A&amp;B</Value></Tag></TagSet></Tagging>"),
        (204, ""),
    ]).await;
    assert_eq!(post(&state, "/s3/put_object_tagging", r#"{"bucket":"b","key":"k","version_id":"v+1","tags":[{"key":"project","value":"A&B"}]}"#).await.status_code(), 200);
    let body = r#"{"bucket":"b","key":"k","version_id":"v+1"}"#;
    let get = post(&state, "/s3/get_object_tagging", body).await;
    assert_eq!(get.status_code(), 200);
    assert!(
        std::str::from_utf8(get.body_slice())
            .unwrap()
            .contains("A&B")
    );
    assert_eq!(
        post(&state, "/s3/delete_object_tagging", body)
            .await
            .status_code(),
        200
    );
    let requests = task.await.unwrap();
    assert_eq!(
        requests.iter().map(|r| r.method()).collect::<Vec<_>>(),
        ["PUT", "GET", "DELETE"]
    );
    for request in &requests {
        assert!(request.uri().contains("versionId=v%2B1"));
        assert!(request.uri().contains("tagging"));
    }
    assert!(
        std::str::from_utf8(requests[0].body_slice())
            .unwrap()
            .contains("A&amp;B")
    );
}

#[tokio::test]
async fn upload_notification_reports_partial_success_and_skips_slack_on_upload_failure() {
    for (s3_status, slack_reply, notified) in [
        (200, r#"{"ok":true,"ts":"123.456"}"#, true),
        (200, r#"{"ok":false,"error":"channel_not_found"}"#, false),
        (403, "", false),
    ] {
        let mut replies = vec![(s3_status, "")];
        if s3_status == 200 {
            replies.push((200, slack_reply));
        }
        let (state, task) = upstream(replies).await;
        let response = post(&state, "/s3/put_object_and_notify", r#"{"bucket":"b","key":"report.txt","file_data_base64":"aGk=","content_type":"text/plain","channel":"C1","text":"Report","expires_in_secs":900}"#).await;
        let requests = task.await.unwrap();
        assert_eq!(requests[0].body_slice(), b"hi");
        if s3_status == 200 {
            assert_eq!(response.status_code(), 200);
            let json = nojson::RawJson::parse(std::str::from_utf8(response.body_slice()).unwrap())
                .unwrap();
            assert!(
                bool::try_from(
                    json.value()
                        .to_member("uploaded")
                        .unwrap()
                        .required()
                        .unwrap()
                )
                .unwrap()
            );
            assert_eq!(
                bool::try_from(
                    json.value()
                        .to_member("notified")
                        .unwrap()
                        .required()
                        .unwrap()
                )
                .unwrap(),
                notified
            );
            let url = string_member(response.body_slice(), "url");
            assert!(url.contains("X-Amz-Expires=900"));
            assert_eq!(
                string_member(requests[1].body_slice(), "text"),
                format!("Report\n{url}")
            );
            if !notified {
                assert_eq!(
                    string_member(response.body_slice(), "notification_error"),
                    "channel_not_found"
                );
            }
        } else {
            assert_eq!(response.status_code(), 500);
            assert_eq!(requests.len(), 1);
        }
    }
}

#[tokio::test]
async fn invalid_inputs_fail_before_network() {
    let (state, task) = upstream(vec![]).await;
    for (path, body) in [
        (
            "/slack/message",
            r#"{"channel":"C1","text":"x","blocks":{}}"#,
        ),
        (
            "/slack/message",
            r#"{"channel":"C1","text":"x","thread_ts":1}"#,
        ),
        ("/slack/message/update", r#"{"channel":"C1","text":"x"}"#),
        (
            "/s3/copy_object",
            r#"{"bucket":"b","key":"k","source_bucket":"b","source_key":""}"#,
        ),
        (
            "/s3/put_object_tagging",
            r#"{"bucket":"b","key":"k","tags":[{"key":"a","value":"1"},{"key":"a","value":"2"}]}"#,
        ),
        (
            "/s3/put_object_tagging",
            r#"{"bucket":"b","key":"k","tags":null}"#,
        ),
        (
            "/s3/put_object_and_notify",
            r#"{"bucket":"b","key":"k","file_data_base64":"aGk=","channel":"C1","expires_in_secs":0}"#,
        ),
        (
            "/s3/put_object_and_notify",
            r#"{"bucket":"b","key":"k","file_data_base64":"!invalid","channel":"C1"}"#,
        ),
    ] {
        assert_eq!(
            post(&state, path, body).await.status_code(),
            400,
            "{path}: {body}"
        );
    }
    task.await.unwrap();
}

/// 本番と同じ Router へ生の HTTP を送り、応答全体を返す。
async fn raw(state: &AppState, request: String) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let state = state.clone();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        super::handle_connection(socket, state).await;
    });
    client.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    timeout(Duration::from_secs(5), client.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    server.await.unwrap();
    String::from_utf8_lossy(&response).into_owned()
}

fn post_request(path: &str, headers: &str, body: &str) -> String {
    format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n{body}",
        body.len()
    )
}

/// HTTP 層の境界のうち、`http_interface.golden` の組み合わせにないもの。
#[tokio::test]
async fn http_layer_edge_cases() {
    let list = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
    let (state, upstream) = upstream(vec![(200, list)]).await;
    // sandbox で開いた文書は `Origin: null` を送る。更新 API は呼べない。
    let response = raw(
        &state,
        post_request(
            "/s3/delete_bucket",
            "Origin: null\r\nContent-Type: application/json\r\n",
            r#"{"bucket":"b"}"#,
        ),
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 403"), "{response}");
    // charset 付きの JSON も受け付ける。
    let response = raw(
        &state,
        post_request(
            "/s3/list_objects_v2",
            "Content-Type: application/json; charset=utf-8\r\n",
            r#"{"bucket":"b"}"#,
        ),
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(upstream.await.unwrap().len(), 1);
    // ストリーミング upload の bucket と key は、空なら S3 へ送らずに断る。
    for query in ["bucket=&key=k", "bucket=b&key="] {
        let response = raw(
            &state,
            post_request(&format!("/s3/put_object_stream?{query}"), "", "hi"),
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 400"), "{query}: {response}");
    }
    // x-request-id がない要求にも、ちょうど1つ採番して返す。
    let response = raw(
        &state,
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".into(),
    )
    .await
    .to_ascii_lowercase();
    let head = response.split("\r\n\r\n").next().unwrap();
    assert_eq!(head.matches("\r\nx-request-id: req-").count(), 1, "{head}");
}

/// TCP を使わず、メモリ上の接続で本番と同じ Router へ生の HTTP を送る。
/// ポートを消費しないので、大量の要求を続けて送れる。
async fn raw_in_memory(state: &AppState, request: String) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (mut client, server) = tokio::io::duplex(1 << 20);
    let state = state.clone();
    let server = tokio::spawn(super::handle_connection(server, state));
    client.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    timeout(Duration::from_secs(5), client.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    server.await.unwrap();
    String::from_utf8(response).unwrap()
}

/// 通知の一覧と再試行は、dashboard のオリジンからのブラウザー要求だけを通す。
#[tokio::test]
async fn notification_review_is_limited_to_dashboard_origin() {
    let (state, _task) = upstream(vec![]).await;
    let allowed = "https://dashboard.internal.qroksera.com";
    let request = |method: &str, path: &str, headers: &str| {
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{headers}\r\n")
    };
    // クラスタ内のクライアントはどちらのヘッダーも送らない。DB が無いので 503 まで進む。
    let response = raw_in_memory(&state, request("GET", "/notifications", "")).await;
    assert!(response.starts_with("HTTP/1.1 503"), "{response}");
    for (origin, expected) in [
        (allowed, 503),
        ("https://attacker.example", 403),
        ("null", 403),
    ] {
        let headers = format!("Origin: {origin}\r\n");
        let response = raw_in_memory(&state, request("GET", "/notifications", &headers)).await;
        assert!(
            response.starts_with(&format!("HTTP/1.1 {expected}")),
            "GET {origin}: {response}"
        );
        assert!(
            response
                .to_ascii_lowercase()
                .contains(&format!("access-control-allow-origin: {allowed}")),
            "GET {origin}: {response}"
        );
        let response =
            raw_in_memory(&state, request("POST", "/notifications/1/retry", &headers)).await;
        assert!(
            response.starts_with(&format!("HTTP/1.1 {expected}")),
            "POST retry {origin}: {response}"
        );
    }
    // Origin が無くても Sec-Fetch-Site があればブラウザーからの要求として扱う。
    let response = raw_in_memory(
        &state,
        request("GET", "/notifications", "Sec-Fetch-Site: same-origin\r\n"),
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 403"), "{response}");
    // 新規作成（POST /notifications）は dashboard のオリジンからも通さない。
    let response = raw_in_memory(
        &state,
        format!(
            "POST /notifications HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nOrigin: {allowed}\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{{}}"
        ),
    )
    .await;
    assert!(response.starts_with("HTTP/1.1 403"), "{response}");
}

/// HTTP の I/F を固定する。経路・メソッド・ヘッダーの組み合わせごとに、
/// 状態コード・ヘッダー・本文を期待値ファイルと比べる。上流には接続できない状態で実行する。
#[tokio::test]
async fn http_interface_matches_golden() {
    // 上流はポートを持ち続け、接続をすぐ切る。
    let closing = crate::testing::ClosingUpstream::start().await;
    let endpoint = closing.endpoint.clone();
    let (mut state, _upstream) = upstream(vec![]).await;
    state.settings.s3_endpoint = Some(endpoint.clone());
    state.settings.slack_api_base_url = endpoint;
    let paths = [
        "/health",
        "/health/",
        "/health?x=1",
        "/metrics",
        "/openapi.json",
        "/notifications",
        "/notifications/",
        "/notifications/1",
        "/notifications/x",
        "/notifications/retry",
        "/notifications/1/retry",
        "/slack/message",
        "/slack/message/update",
        "/slack/upload/image",
        "/slack/upload/pdf",
        "/slack/upload/other",
        "/s3/put_object_base64",
        "/s3/put_object_stream?bucket=b&key=k",
        "/s3/put_object_stream",
        "/s3/put_object_and_notify",
        "/s3/get_object_base64",
        "/s3/head_object",
        "/s3/delete_object",
        "/s3/delete_objects",
        "/s3/copy_object",
        "/s3/get_object_tagging",
        "/s3/put_object_tagging",
        "/s3/delete_object_tagging",
        "/s3/list_objects_v2",
        "/s3/create_multipart_upload",
        "/s3/upload_part_base64",
        "/s3/complete_multipart_upload",
        "/s3/abort_multipart_upload",
        "/s3/list_parts",
        "/s3/list_multipart_uploads",
        "/s3/presigned_get_object",
        "/s3/presigned_put_object",
        "/s3/browser_get_object",
        "/s3/browser_open?bucket=pdfs&key=x",
        "/s3/browser_open?bucket=pdfs&key=hitomi/a.pdf&key=x",
        "/s3/preview/b/k.pdf",
        "/s3/preview/b",
        "/s3/list_buckets",
        "/s3/create_bucket",
        "/s3/head_bucket",
        "/s3/delete_bucket",
        "/s3/missing",
        "/s3/x_base64",
        "/missing",
    ];
    let variants = [
        "Content-Type: application/json\r\n",
        "",
        "Content-Type: text/plain\r\n",
        "Origin: https://dashboard.internal.qroksera.com\r\nContent-Type: application/json\r\n",
        "Origin: https://attacker.example\r\nContent-Type: application/json\r\n",
        "Sec-Fetch-Site: same-origin\r\nContent-Type: application/json\r\n",
    ];
    // ブラウザーからの要求の制限と Content-Type の確認は POST だけに効くので、
    // ヘッダーの組み合わせは POST にだけ掛ける。
    // 経路が受けるのは GET・POST・OPTIONS だけ。ほかのメソッドは経路によらず同じ扱いなので、
    // S3 以外・S3・存在しない経路の代表にだけ送る。
    let other_methods = ["/health", "/s3/head_object", "/missing"];
    let mut requests = Vec::new();
    for path in paths {
        let methods: &[&str] = if other_methods.contains(&path) {
            &["GET", "POST", "PUT", "DELETE", "OPTIONS", "HEAD"]
        } else {
            &["GET", "POST", "OPTIONS"]
        };
        for &method in methods {
            let variants = if method == "POST" {
                &variants[..]
            } else {
                &variants[..1]
            };
            for headers in variants {
                requests.push((method, path, *headers));
            }
        }
    }
    use futures_util::StreamExt;
    // 順序を保ったまま並行に送る。
    let lines: Vec<String> = futures_util::stream::iter(requests)
        .map(|(method, path, headers)| {
            let state = state.clone();
            async move {
                let request = format!(
                    "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nx-request-id: fixed\r\nContent-Length: 2\r\n{headers}\r\n{{}}"
                );
                let response = raw_in_memory(&state, request).await;
                let (head, body) = response.split_once("\r\n\r\n").unwrap_or((&response, ""));
                let mut lines: Vec<String> = head
                    .lines()
                    .skip(1)
                    .map(str::to_ascii_lowercase)
                    .filter(|line| !line.starts_with("date:"))
                    .collect();
                lines.sort();
                let body = if body.len() > 1024 {
                    format!("<{} bytes> {}…", body.len(), &body[..64])
                } else {
                    body.to_string()
                };
                format!(
                    "{method} {path} [{}] => {} | {} | {body}\n",
                    headers.trim_end().replace("\r\n", "; "),
                    head.lines().next().unwrap_or(""),
                    lines.join(", "),
                )
            }
        })
        .buffered(32)
        .collect()
        .await;
    drop(closing);
    let out = lines.concat();
    assert_golden("http_interface.golden", &out);
}

/// `put_object_and_notify` は Slack の失敗理由を `notification_error` としてそのまま返す。
/// Slack の呼び出しを変えても、この文字列が変わらないことを固定する。
#[tokio::test]
async fn notification_error_strings_match_golden() {
    use std::fmt::Write;
    let request = r#"{"bucket":"b","key":"report.txt","file_data_base64":"aGk=","channel":"C1","text":"Report"}"#;
    let mut out = String::new();
    for (label, status, body) in [
        ("ok", 200, r#"{"ok":true,"ts":"1.2"}"#),
        (
            "api error",
            200,
            r#"{"ok":false,"error":"channel_not_found"}"#,
        ),
        ("api error without code", 200, r#"{"ok":false}"#),
        ("missing ok", 200, r#"{"ts":"1.2"}"#),
        ("ok is not a bool", 200, r#"{"ok":"true"}"#),
        ("not json", 200, "<html>"),
        ("empty body", 200, ""),
        ("array", 200, "[]"),
        ("server error", 500, "oops"),
    ] {
        let (state, task) = upstream(vec![(200, ""), (status, body)]).await;
        let response = post(&state, "/s3/put_object_and_notify", request).await;
        task.await.unwrap();
        let json =
            nojson::RawJson::parse(std::str::from_utf8(response.body_slice()).unwrap()).unwrap();
        let notified = json
            .value()
            .to_member("notified")
            .unwrap()
            .required()
            .unwrap();
        let error = json
            .value()
            .to_member("notification_error")
            .unwrap()
            .required()
            .unwrap();
        writeln!(
            out,
            "{label} ({status} {body}) => {} notified={} notification_error={}",
            response.status_code(),
            notified.as_raw_str(),
            error.as_raw_str()
        )
        .unwrap();
    }
    // 上流はポートを持ち続け、接続をすぐ切る。
    let closing = crate::testing::ClosingUpstream::start().await;
    let endpoint = closing.endpoint.clone();
    let (mut state, task) = upstream(vec![(200, "")]).await;
    state.settings.slack_api_base_url = endpoint.clone();
    let response = post(&state, "/s3/put_object_and_notify", request).await;
    task.await.unwrap();
    drop(closing);
    let json = nojson::RawJson::parse(std::str::from_utf8(response.body_slice()).unwrap()).unwrap();
    let error = json
        .value()
        .to_member("notification_error")
        .unwrap()
        .required()
        .unwrap();
    writeln!(
        out,
        "connection closed => {} notification_error={}",
        response.status_code(),
        error.as_raw_str().replace(&endpoint, "<slack>")
    )
    .unwrap();
    assert_golden("notification_errors.golden", &out);
}

/// ラベル・要求 URI・本文・上流が順に返す応答。
type UploadCase<'a> = (&'a str, &'a str, &'a [u8], &'a [(u16, &'a str)]);

/// 同期のファイル送信（`/slack/upload/{image,pdf}`）が Slack へ送る要求と、利用者への応答を固定する。
#[tokio::test]
async fn slack_upload_requests_match_golden() {
    use std::fmt::Write;
    let png = b"\x89PNG\r\n\x1a\nimage".to_vec();
    let mut out = String::new();
    // 上流は応答を順に返す。upload_url は上流自身を指す。
    let cases: [UploadCase; 5] = [
        (
            "image ok",
            "/slack/upload/image?channel=C1&file_name=a+b.png",
            &png,
            &[
                (
                    200,
                    r#"{"ok":true,"upload_url":"<endpoint>/upload/1","file_id":"F1"}"#,
                ),
                (200, "OK - 5"),
                (200, r#"{"ok":true,"files":[{"id":"F1"}]}"#),
            ],
        ),
        (
            "pdf default name",
            "/slack/upload/pdf?channel=C1",
            b"%PDF-1.7",
            &[
                (
                    200,
                    r#"{"ok":true,"upload_url":"<endpoint>/upload/2","file_id":"F2"}"#,
                ),
                (200, ""),
                (200, r#"{"ok":true}"#),
            ],
        ),
        (
            "ticket rejected",
            "/slack/upload/image?channel=C1",
            &png,
            &[(200, r#"{"ok":false,"error":"invalid_auth"}"#)],
        ),
        (
            "share rejected",
            "/slack/upload/image?channel=C1",
            &png,
            &[
                (
                    200,
                    r#"{"ok":true,"upload_url":"<endpoint>/upload/3","file_id":"F3"}"#,
                ),
                (200, ""),
                (200, r#"{"ok":false,"error":"channel_not_found"}"#),
            ],
        ),
        (
            "share invalid json",
            "/slack/upload/image?channel=C1",
            &png,
            &[
                (
                    200,
                    r#"{"ok":true,"upload_url":"<endpoint>/upload/4","file_id":"F4"}"#,
                ),
                (200, ""),
                (200, "nope"),
            ],
        ),
    ];
    for (label, uri, body, replies) in cases {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let replies: Vec<(u16, String)> = replies
            .iter()
            .map(|(status, body)| (*status, body.replace("<endpoint>", &endpoint)))
            .collect();
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (status, body) in replies {
                let (mut socket, _) = listener.accept().await.unwrap();
                let request = crate::testing::read_request(&mut socket).await.unwrap();
                requests.push(request);
                let response = format!(
                    "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
            requests
        });
        let (mut state, _unused) = upstream(vec![]).await;
        state.settings.slack_api_base_url = endpoint.clone();
        let content_type = if uri.contains("pdf") {
            "application/pdf"
        } else {
            "image/png"
        };
        let request = Request::new("POST", uri)
            .unwrap()
            .header("Content-Type", content_type)
            .unwrap()
            .body(body.to_vec());
        let response = timeout(Duration::from_secs(5), process_request(request, &state))
            .await
            .unwrap();
        let requests = task.await.unwrap();
        writeln!(
            out,
            "{label}: {} {}",
            response.status_code(),
            String::from_utf8_lossy(response.body_slice())
        )
        .unwrap();
        for request in requests {
            writeln!(
                out,
                "  {} {} authorization={:?} content-type={:?} body={:?}",
                request.method(),
                request.uri(),
                request.get_header("authorization"),
                request.get_header("content-type"),
                String::from_utf8_lossy(request.body_slice())
            )
            .unwrap();
        }
    }
    assert_golden("slack_upload.golden", &out);
}

/// 決まった応答を1回だけ返す上流。
async fn canned_upstream(status: u16, headers: &'static str, body: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        if crate::testing::read_request(&mut socket).await.is_none() {
            return;
        }
        let response = format!(
            "HTTP/1.1 {status} OK\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(response.as_bytes()).await.unwrap();
    });
    endpoint
}

/// 署名付き URL の、実行ごとに変わる部分を伏せる。
fn mask_signature(text: &str) -> String {
    let mut out = String::new();
    for part in text.split('&') {
        if !out.is_empty() {
            out.push('&');
        }
        match part.split_once('=') {
            Some((name, _))
                if ["X-Amz-Date", "X-Amz-Signature", "X-Amz-Credential"]
                    .iter()
                    .any(|masked| name.ends_with(masked)) =>
            {
                out.push_str(name);
                out.push_str("=<masked>");
            }
            _ => out.push_str(part),
        }
    }
    out
}

/// S3 の各操作が成功したときの応答本文を固定する。
#[tokio::test]
async fn s3_success_responses_match_golden() {
    use std::fmt::Write;
    let etag = "ETag: \"etag-1\"\r\nx-amz-version-id: v1\r\n";
    let cases: &[(&str, &str, u16, &'static str, &'static str)] = &[
        (
            "/s3/put_object_base64",
            r#"{"bucket":"b","key":"k","file_data_base64":"aGk=","content_type":"text/plain"}"#,
            200,
            etag,
            "",
        ),
        (
            "/s3/get_object_base64",
            r#"{"bucket":"b","key":"k"}"#,
            200,
            "Content-Type: text/plain\r\nETag: \"etag-1\"\r\nLast-Modified: Wed, 21 Oct 2026 07:28:00 GMT\r\nx-amz-version-id: v1\r\nx-amz-meta-owner: me\r\n",
            "hello",
        ),
        (
            "/s3/head_object",
            r#"{"bucket":"b","key":"k"}"#,
            200,
            "Content-Type: text/plain\r\nETag: \"etag-1\"\r\nLast-Modified: Wed, 21 Oct 2026 07:28:00 GMT\r\nx-amz-meta-owner: me\r\n",
            "",
        ),
        (
            "/s3/head_object",
            r#"{"bucket":"b","key":"missing"}"#,
            404,
            "",
            "",
        ),
        (
            "/s3/delete_object",
            r#"{"bucket":"b","key":"k"}"#,
            204,
            "x-amz-delete-marker: true\r\nx-amz-version-id: v2\r\n",
            "",
        ),
        (
            "/s3/delete_objects",
            r#"{"bucket":"b","objects":[{"key":"a"},{"key":"b","version_id":"v"}],"quiet":false}"#,
            200,
            "",
            "<DeleteResult><Deleted><Key>a</Key></Deleted><Deleted><Key>b</Key><VersionId>v</VersionId><DeleteMarker>true</DeleteMarker><DeleteMarkerVersionId>m</DeleteMarkerVersionId></Deleted><Error><Key>c</Key><Code>AccessDenied</Code><Message>no</Message></Error></DeleteResult>",
        ),
        (
            "/s3/list_objects_v2",
            r#"{"bucket":"b","prefix":"p/","delimiter":"/","max_keys":2}"#,
            200,
            "",
            "<ListBucketResult><Name>b</Name><Prefix>p/</Prefix><Delimiter>/</Delimiter><MaxKeys>2</MaxKeys><KeyCount>2</KeyCount><IsTruncated>true</IsTruncated><NextContinuationToken>t2</NextContinuationToken><Contents><Key>p/a.pdf</Key><LastModified>2026-10-21T07:28:00.000Z</LastModified><ETag>\"e\"</ETag><Size>12</Size><StorageClass>STANDARD</StorageClass></Contents><CommonPrefixes><Prefix>p/sub/</Prefix></CommonPrefixes></ListBucketResult>",
        ),
        (
            "/s3/copy_object",
            r#"{"bucket":"b","key":"k2","source_bucket":"b","source_key":"k"}"#,
            200,
            "x-amz-version-id: v3\r\nx-amz-copy-source-version-id: v1\r\n",
            "<CopyObjectResult><ETag>\"etag-2\"</ETag><LastModified>2026-10-21T07:28:00.000Z</LastModified></CopyObjectResult>",
        ),
        (
            "/s3/get_object_tagging",
            r#"{"bucket":"b","key":"k"}"#,
            200,
            "x-amz-version-id: v1\r\n",
            "<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>b</Key><Value>2</Value></Tag></TagSet></Tagging>",
        ),
        (
            "/s3/put_object_tagging",
            r#"{"bucket":"b","key":"k","tags":[{"key":"a","value":"1"}]}"#,
            200,
            "x-amz-version-id: v1\r\n",
            "",
        ),
        (
            "/s3/delete_object_tagging",
            r#"{"bucket":"b","key":"k"}"#,
            204,
            "x-amz-version-id: v1\r\n",
            "",
        ),
        (
            "/s3/create_multipart_upload",
            r#"{"bucket":"b","key":"k","content_type":"video/mp4"}"#,
            200,
            "",
            "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>u1</UploadId></InitiateMultipartUploadResult>",
        ),
        (
            "/s3/upload_part_base64",
            r#"{"bucket":"b","key":"k","upload_id":"u1","part_number":1,"part_data_base64":"aGk="}"#,
            200,
            "ETag: \"p1\"\r\n",
            "",
        ),
        (
            "/s3/complete_multipart_upload",
            r#"{"bucket":"b","key":"k","upload_id":"u1","parts":[{"part_number":1,"e_tag":"\"p1\""}]}"#,
            200,
            "x-amz-version-id: v1\r\n",
            "<CompleteMultipartUploadResult><Location>http://s3/b/k</Location><Bucket>b</Bucket><Key>k</Key><ETag>\"final\"</ETag></CompleteMultipartUploadResult>",
        ),
        (
            "/s3/abort_multipart_upload",
            r#"{"bucket":"b","key":"k","upload_id":"u1"}"#,
            204,
            "",
            "",
        ),
        (
            "/s3/list_parts",
            r#"{"bucket":"b","key":"k","upload_id":"u1","max_parts":10}"#,
            200,
            "",
            "<ListPartsResult><Bucket>b</Bucket><Key>k</Key><UploadId>u1</UploadId><PartNumberMarker>0</PartNumberMarker><NextPartNumberMarker>1</NextPartNumberMarker><MaxParts>10</MaxParts><IsTruncated>false</IsTruncated><StorageClass>STANDARD</StorageClass><Part><PartNumber>1</PartNumber><LastModified>2026-10-21T07:28:00.000Z</LastModified><ETag>\"p1\"</ETag><Size>2</Size></Part></ListPartsResult>",
        ),
        (
            "/s3/list_multipart_uploads",
            r#"{"bucket":"b","prefix":"p/"}"#,
            200,
            "",
            "<ListMultipartUploadsResult><Bucket>b</Bucket><KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker><NextKeyMarker>p/k</NextKeyMarker><NextUploadIdMarker>u1</NextUploadIdMarker><Prefix>p/</Prefix><MaxUploads>1000</MaxUploads><IsTruncated>false</IsTruncated><Upload><Key>p/k</Key><UploadId>u1</UploadId><Initiated>2026-10-21T07:28:00.000Z</Initiated><StorageClass>STANDARD</StorageClass></Upload><CommonPrefixes><Prefix>p/x/</Prefix></CommonPrefixes></ListMultipartUploadsResult>",
        ),
        (
            "/s3/list_buckets",
            "{}",
            200,
            "",
            "<ListAllMyBucketsResult><Buckets><Bucket><Name>b</Name><CreationDate>2026-10-21T07:28:00.000Z</CreationDate></Bucket></Buckets><Owner><ID>o</ID></Owner></ListAllMyBucketsResult>",
        ),
        (
            "/s3/create_bucket",
            r#"{"bucket":"b"}"#,
            200,
            "Location: /b\r\n",
            "",
        ),
        (
            "/s3/head_bucket",
            r#"{"bucket":"b"}"#,
            200,
            "x-amz-bucket-region: us-east-1\r\n",
            "",
        ),
        ("/s3/delete_bucket", r#"{"bucket":"b"}"#, 204, "", ""),
        (
            "/s3/put_object_and_notify",
            r#"{"bucket":"b","key":"k","file_data_base64":"aGk=","channel":"C1","text":"t"}"#,
            200,
            etag,
            "",
        ),
    ];
    // 上流はポートを持ち続け、接続をすぐ切る。
    let closing = crate::testing::ClosingUpstream::start().await;
    let slack = closing.endpoint.clone();
    let mut out = String::new();
    for (path, body, status, headers, reply) in cases {
        let endpoint = canned_upstream(*status, headers, reply).await;
        let mut state = AppState {
            database: None,
            client: crate::http_client::new(),
            settings: Settings::for_test(&endpoint),
        };
        state.settings.slack_api_base_url = slack.clone();
        let response = post(&state, path, body).await;
        let text = String::from_utf8_lossy(response.body_slice())
            .replace(&endpoint, "<s3>")
            .replace(&slack, "<slack>");
        let text = mask_signature(&text);
        writeln!(out, "{path} {body} => {} {text}", response.status_code()).unwrap();
    }
    for path in ["/s3/presigned_get_object", "/s3/presigned_put_object"] {
        let state = AppState {
            database: None,
            client: crate::http_client::new(),
            settings: Settings::for_test("http://s3.test"),
        };
        let response = post(
            &state,
            path,
            r#"{"bucket":"b","key":"a b.pdf","expires_in_secs":60}"#,
        )
        .await;
        let text = mask_signature(&String::from_utf8_lossy(response.body_slice()));
        writeln!(out, "{path} => {} {text}", response.status_code()).unwrap();
    }
    let mut state = AppState {
        database: None,
        client: crate::http_client::new(),
        settings: Settings::for_test("http://s3.test"),
    };
    state.settings.s3_browser_endpoint = Some("https://s3.example".into());
    let response = post(
        &state,
        "/s3/browser_get_object",
        r#"{"bucket":"pdfs","key":"hitomi/a.pdf"}"#,
    )
    .await;
    let text = mask_signature(&String::from_utf8_lossy(response.body_slice()));
    writeln!(
        out,
        "/s3/browser_get_object => {} cache-control={:?} {text}",
        response.status_code(),
        response.get_header("cache-control")
    )
    .unwrap();
    drop(closing);
    assert_golden("s3_success.golden", &out);
}

/// viewer のリンクは署名済み URL へ転送し、外部 endpoint がなければ 503 を返す。
#[tokio::test]
async fn browser_open_redirects_to_the_signed_url() {
    let mut state = AppState {
        database: None,
        client: crate::http_client::new(),
        settings: Settings::for_test("http://s3.test"),
    };
    let uri = "/s3/browser_open?bucket=pdfs&key=hitomi%2Fa.pdf";
    let response = process_request(Request::new("GET", uri).unwrap(), &state).await;
    // 本文は汎用の problem details になるが、handler が付けた Cache-Control は残る。
    assert_eq!(response.status_code(), 503);
    assert_eq!(
        response.get_header("content-type"),
        Some("application/problem+json")
    );
    assert_eq!(response.get_header("cache-control"), Some("no-store"));

    state.settings.s3_browser_endpoint = Some("https://s3.example".into());
    let response = process_request(Request::new("GET", uri).unwrap(), &state).await;
    assert_eq!(response.status_code(), 307);
    let location = response.get_header("location").unwrap();
    assert!(
        location
            .starts_with("https://s3.example/pdfs/hitomi/a.pdf?X-Amz-Algorithm=AWS4-HMAC-SHA256&"),
        "{location}"
    );
    assert!(location.contains("X-Amz-Expires=900"), "{location}");
    assert_eq!(response.get_header("cache-control"), Some("no-store"));
    assert_eq!(response.get_header("referrer-policy"), Some("no-referrer"));
    assert!(response.body_slice().is_empty());
}
