use api_hub::testing::{BodyBytesExt, assert_golden};
use api_hub::{
    config::{settings::Settings, state::AppState},
    database,
    notifications::{self, Notification},
};
use sqlx::{Row, postgres::PgPoolOptions};
use tokio::{io::AsyncWriteExt, net::TcpListener};

async fn isolated_pool() -> (sqlx::PgPool, sqlx::PgPool, String) {
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&std::env::var("TEST_DATABASE_URL").expect("isolated database required"))
        .await
        .unwrap();
    let unique: String = sqlx::query_scalar("SELECT replace(gen_random_uuid()::text,'-','')")
        .fetch_one(&admin)
        .await
        .unwrap();
    let schema = format!("notification_test_{unique}");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let path = format!("SET search_path TO {schema}");
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .after_connect(move |connection, _| {
            let path = path.clone();
            Box::pin(async move {
                sqlx::query(sqlx::AssertSqlSafe(path.as_str()))
                    .execute(connection)
                    .await?;
                Ok(())
            })
        })
        .connect(&std::env::var("TEST_DATABASE_URL").expect("isolated database required"))
        .await
        .unwrap();
    (pool, admin, schema)
}

/// 専用の空DBでのみ実行する。通常のunit testからは本番DBへ接続しない。
/// 同時の登録と claim、lease 切れ、キューのメトリクス。
/// 状態ごとの結果は `delivery_outcomes.golden`、API の応答は `notification_api.golden` が確かめる。
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn durable_notifications() {
    let (pool, admin, schema) = isolated_pool().await;
    database::migrate(&pool).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let state = AppState {
        database: Some(pool.clone()),
        client: api_hub::http_client::new(),
        settings: Settings {
            s3_endpoint: None,
            ..Settings::for_test(&format!("http://{}", listener.local_addr().unwrap()))
        },
    };
    let item = Notification {
        producer: "test".into(),
        file: None,
        event_id: "event-1".into(),
        channel: "C1".into(),
        text: "hello".into(),
    };
    // 同じ通知を同時に登録しても1件になる。
    let (first, second) = tokio::join!(
        notifications::enqueue(&pool, &item),
        notifications::enqueue(&pool, &item)
    );
    let id = first.unwrap().0;
    assert_eq!(id, second.unwrap().0);
    // 2つの worker が同時に claim しても、送るのは1回だけ。
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        api_hub::testing::read_request(&mut socket).await.unwrap();
        let body = r#"{"ok":true,"ts":"123.4"}"#;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    });
    let (a, b) = tokio::join!(
        notifications::deliver_one(&state),
        notifications::deliver_one(&state)
    );
    assert_ne!(a.unwrap(), b.unwrap());
    server.await.unwrap();
    let row = sqlx::query("SELECT state,attempts FROM notifications WHERE id=$1")
        .bind(id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(row.get::<String, _>("state"), "sent");
    assert_eq!(row.get::<i32, _>("attempts"), 1);
    // lease が切れた送信中の通知は、Slack が受け取ったか分からないので結果不明にする。
    let expired = Notification {
        event_id: "expired".into(),
        ..item
    };
    let expired = notifications::enqueue(&pool, &expired).await.unwrap().0;
    sqlx::query("UPDATE notifications SET state='sending',lease_until=now()-interval '1 second' WHERE id=$1").bind(expired).execute(&pool).await.unwrap();
    assert!(!notifications::deliver_one(&state).await.unwrap());
    let status: String = sqlx::query_scalar("SELECT state FROM notifications WHERE id=$1")
        .bind(expired)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(status, "uncertain");
    queue_metrics_track_age_and_last_success(&pool, &state).await;
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

/// キューのメトリクス: 滞留の年齢、結果不明の件数、最終成功時刻。
/// 終了時の配送待ちは `integrated_api_delivers_and_drains_with_shared_three_connection_pool` が実プロセスで確かめる。
async fn queue_metrics_track_age_and_last_success(pool: &sqlx::PgPool, state: &AppState) {
    sqlx::query("UPDATE notifications SET state='sent'")
        .execute(pool)
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut state = state.clone();
    state.settings.slack_api_base_url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        api_hub::testing::read_request(&mut socket).await.unwrap();
        let body = r#"{"ok":true,"ts":"metrics"}"#;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    });
    let mut ids = Vec::new();
    for event in ["metrics-first", "metrics-second"] {
        let item = Notification {
            producer: "test".into(),
            event_id: event.into(),
            channel: "C1".into(),
            text: "metrics".into(),
            file: None,
        };
        ids.push(notifications::enqueue(pool, &item).await.unwrap().0);
    }
    sqlx::query("UPDATE notifications SET created_at=now()-interval '1 hour' WHERE id=ANY($1)")
        .bind(&ids)
        .execute(pool)
        .await
        .unwrap();
    let metrics = api_hub::queue_metrics::render(pool).await.unwrap();
    let age: f64 = metrics
        .lines()
        .find(|line| line.starts_with("application_queue_oldest_pending_age_seconds{"))
        .unwrap()
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap();
    assert!(age >= 3600.0);
    assert!(notifications::deliver_one(&state).await.unwrap());
    server.await.unwrap();
    sqlx::query("UPDATE notifications SET state='uncertain' WHERE id=$1")
        .bind(ids[1])
        .execute(pool)
        .await
        .unwrap();
    let metrics = api_hub::queue_metrics::render(pool).await.unwrap();
    assert!(
        metrics.contains("application_queue_jobs{queue=\"notifications\",state=\"uncertain\"} 1")
    );
    assert!(
        metrics.contains("application_queue_oldest_pending_age_seconds{queue=\"notifications\"} 0")
    );
    let last: f64 = metrics
        .lines()
        .find(|line| line.starts_with("application_queue_last_success_timestamp_seconds{"))
        .unwrap()
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap();
    assert!(last > 0.0);
    assert_eq!(
        api_hub::queue_metrics::handle(&state)
            .await
            .status()
            .as_u16(),
        200
    );
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn integrated_api_delivers_and_drains_with_shared_three_connection_pool() {
    use tokio::{
        sync::oneshot,
        time::{Duration, timeout},
    };
    let (pool, admin, schema) = isolated_pool().await;
    database::migrate(&pool).await.unwrap();
    let slack = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slack_url = format!("http://{}", slack.local_addr().unwrap());
    let (received, arrival) = oneshot::channel();
    let (release, wait) = oneshot::channel();
    let fixture = tokio::spawn(async move {
        let (mut socket, _) = slack.accept().await.unwrap();
        let request = api_hub::testing::read_request(&mut socket).await.unwrap();
        assert!(request.uri().ends_with("/chat.postMessage"));
        // 以前の serde_json の出力とバイト単位で同じ。
        assert_eq!(
            request.body_slice(),
            br#"{"channel":"C1","text":"fixture"}"#
        );
        received.send(()).unwrap();
        wait.await.unwrap();
        let body = r#"{"ok":true,"ts":"fixture"}"#;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    });
    // 実CLIとSIGTERMで終了境界を確認する（HTTP fixture以外へは接続しない）。
    let mut url = url::Url::parse(&std::env::var("TEST_DATABASE_URL").unwrap()).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let mut process = tokio::process::Command::new(env!("CARGO_BIN_EXE_api-hub"))
        .env("DATABASE_URL", url.as_str())
        .env("PGPOOL_MAX", "3")
        .env("SLACK_BOT_TOKEN", "fixture")
        .env("SLACK_API_BASE_URL", slack_url)
        .env("RUSTFS_S3_ACCESS_KEY_ID", "fixture")
        .env("RUSTFS_S3_SECRET_ACCESS_KEY", "fixture")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let address = "127.0.0.1:3000";
    let base = format!("http://{address}");
    let client = api_hub::http_client::new();
    timeout(Duration::from_secs(5), async {
        loop {
            assert!(process.try_wait().unwrap().is_none());
            if client.get(format!("{base}/health")).send().await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let post = |event| {
        client
            .post(format!("{base}/notifications"))
            .header("content-type", "application/json")
            .body(format!(
                r#"{{"producer":"fixture","event_id":"{event}","channel":"C1","text":"fixture"}}"#
            ))
    };
    assert_eq!(post("first").send().await.unwrap().status(), 202);
    timeout(Duration::from_secs(5), arrival)
        .await
        .unwrap()
        .unwrap();
    // Slack待ち中もpoolを占有せず、API受付・metricsを処理できる。
    assert_eq!(post("second").send().await.unwrap().status(), 202);
    let metrics = client.get(format!("{base}/metrics")).send().await.unwrap();
    assert_eq!(metrics.status(), 200);
    assert!(
        metrics
            .text()
            .await
            .unwrap()
            .contains("state=\"sending\"} 1")
    );
    assert!(
        std::process::Command::new("kill")
            .args(["-TERM", &process.id().unwrap().to_string()])
            .status()
            .unwrap()
            .success()
    );
    timeout(Duration::from_secs(3), async {
        loop {
            if tokio::net::TcpStream::connect(address).await.is_err() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(process.try_wait().unwrap().is_none());
    release.send(()).unwrap();
    assert!(
        timeout(Duration::from_secs(10), process.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    fixture.await.unwrap();
    pool.close().await;
    let states: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT state FROM {schema}.notifications ORDER BY id"
    )))
    .fetch_all(&admin)
    .await
    .unwrap();
    assert_eq!(states, ["sent", "pending"]);
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn migration_cli_does_not_load_http_settings_or_deliver() {
    let (pool, admin, schema) = isolated_pool().await;
    database::migrate(&pool).await.unwrap();
    notifications::enqueue(
        &pool,
        &Notification {
            producer: "fixture".into(),
            event_id: "migration".into(),
            channel: "C1".into(),
            text: "fixture".into(),
            file: None,
        },
    )
    .await
    .unwrap();
    let mut url = url::Url::parse(&std::env::var("TEST_DATABASE_URL").unwrap()).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_api-hub"))
        .arg("--migrate")
        .env("DATABASE_URL", url.as_str())
        .env_remove("SLACK_BOT_TOKEN")
        .env_remove("RUSTFS_S3_ACCESS_KEY_ID")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let state: String = sqlx::query_scalar("SELECT state FROM notifications")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state, "pending");
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
}

/// 通知 API の HTTP 応答と、DB に保存される payload を固定する。
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn notification_api_matches_golden() {
    use std::fmt::Write;
    let (pool, admin, schema) = isolated_pool().await;
    database::migrate(&pool).await.unwrap();
    let state = AppState {
        database: Some(pool.clone()),
        client: api_hub::http_client::new(),
        settings: Settings {
            s3_endpoint: None,
            ..Settings::for_test("http://127.0.0.1:9")
        },
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(api_hub::server::serve(listener, state, async {
        let _ = stopped.await;
    }));
    let client = api_hub::http_client::new();
    let mut out = String::new();
    let hash = "0123456789abcdef".repeat(4);
    let long_text = "a".repeat(16001);
    let posts: Vec<(&str, String)> = vec![
        ("new", r#"{"producer":"p","event_id":"e1","channel":"C1","text":"hello"}"#.into()),
        ("same event", r#"{"producer":"p","event_id":"e1","channel":"C1","text":"hello"}"#.into()),
        ("same event, other order", r#"{"text":"hello","channel":"C1","event_id":"e1","producer":"p"}"#.into()),
        ("changed payload", r#"{"producer":"p","event_id":"e1","channel":"C1","text":"changed"}"#.into()),
        ("escapes and unicode", r#"{"producer":"p","event_id":"e2","channel":"C1","text":"改行\n\"quote\" \\ \u0001 😀 </script>"}"#.into()),
        ("unknown field", r#"{"producer":"p","event_id":"e3","channel":"C1","text":"t","extra":1}"#.into()),
        ("null file", r#"{"producer":"p","event_id":"e4","channel":"C1","text":"t","file":null}"#.into()),
        ("file", format!(r#"{{"producer":"p","event_id":"e5","channel":"C1","text":"t","file":{{"name":"a.png","content_type":"image/png","key":"hitomi-notifications/{hash}.png","bucket":"pdfs"}}}}"#)),
        ("invalid file", format!(r#"{{"producer":"p","event_id":"e6","channel":"C1","text":"t","file":{{"name":"a.png","content_type":"image/jpeg","key":"hitomi-notifications/{hash}.png","bucket":"pdfs"}}}}"#)),
        ("file missing field", r#"{"producer":"p","event_id":"e7","channel":"C1","text":"t","file":{"bucket":"pdfs"}}"#.into()),
        ("missing text", r#"{"producer":"p","event_id":"e8","channel":"C1"}"#.into()),
        ("blank producer", r#"{"producer":" ","event_id":"e9","channel":"C1","text":"t"}"#.into()),
        ("text too long", format!(r#"{{"producer":"p","event_id":"e10","channel":"C1","text":"{long_text}"}}"#)),
        ("wrong type", r#"{"producer":1,"event_id":"e11","channel":"C1","text":"t"}"#.into()),
        ("null text", r#"{"producer":"p","event_id":"e12","channel":"C1","text":null}"#.into()),
        ("duplicate key", r#"{"producer":"p","producer":"q","event_id":"e13","channel":"C1","text":"t"}"#.into()),
        ("array", "[]".into()),
        // serde の構造体は、フィールド順に並べた配列としても読めた。
        ("array form", r#"["p","e15","C1","t",null]"#.into()),
        ("unknown key twice", r#"{"producer":"p","event_id":"e16","channel":"C1","text":"t","x":1,"x":2}"#.into()),
        ("deep unknown field", format!(r#"{{"producer":"p","event_id":"e17","channel":"C1","text":"t","x":{}{}}}"#, "[".repeat(200), "]".repeat(200))),
        ("lone surrogate", r#"{"producer":"p","event_id":"e18","channel":"C1","text":"\ud800"}"#.into()),
        ("bom", "\u{feff}{\"producer\":\"p\",\"event_id\":\"e19\",\"channel\":\"C1\",\"text\":\"t\"}".into()),
        ("not json", "nope".into()),
        ("trailing data", r#"{"producer":"p","event_id":"e14","channel":"C1","text":"t"} x"#.into()),
    ];
    for (label, body) in posts {
        let response = client
            .post(format!("{base}/notifications"))
            .header("content-type", "application/json")
            .body(body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let content_type = response.headers()["content-type"]
            .to_str()
            .unwrap()
            .to_string();
        let body = response.text().await.unwrap();
        writeln!(
            out,
            "POST /notifications ({label}) => {status} {content_type} {body}"
        )
        .unwrap();
    }
    sqlx::query(
        "UPDATE notifications SET state='failed',attempts=8,last_error='x' WHERE event_id='e2'",
    )
    .execute(&pool)
    .await
    .unwrap();
    for (method, path) in [
        // 重複した POST でも連番を消費するため、e2 の ID は 5。
        ("GET", "/notifications"),
        ("GET", "/notifications?state=failed,uncertain"),
        ("GET", "/notifications?state=pending&limit=2"),
        ("GET", "/notifications?before=5&state=failed,uncertain"),
        ("GET", "/notifications?state=unknown"),
        ("GET", "/notifications?state="),
        ("GET", "/notifications?limit=0"),
        ("GET", "/notifications?limit=101"),
        ("GET", "/notifications?before=x"),
        ("GET", "/notifications/1"),
        ("GET", "/notifications/5"),
        ("GET", "/notifications/2"),
        ("GET", "/notifications/999"),
        ("GET", "/notifications/abc"),
        ("POST", "/notifications/1/retry"),
        ("POST", "/notifications/5/retry"),
        ("GET", "/notifications/5"),
        ("POST", "/notifications/999/retry"),
        ("POST", "/notifications/abc/retry"),
        ("GET", "/metrics"),
    ] {
        let response = client
            .request(method.parse().unwrap(), format!("{base}{path}"))
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let content_type = response
            .headers()
            .get("content-type")
            .map(|v| v.to_str().unwrap().to_string())
            .unwrap_or_default();
        let body = response.text().await.unwrap();
        // 経過時間は実行ごとに変わる。
        let body = normalize_timestamps(&body)
            .lines()
            .map(|line| match line.rsplit_once(' ') {
                Some((name, _))
                    if name.starts_with("application_queue_oldest_pending_age_seconds") =>
                {
                    format!("{name} <age>")
                }
                _ => line.to_string(),
            })
            .collect::<Vec<_>>()
            .join("\n");
        writeln!(out, "{method} {path} => {status} {content_type} {body}").unwrap();
    }
    for row in sqlx::query("SELECT id,producer,event_id,channel,state,payload::text AS payload FROM notifications ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap()
    {
        writeln!(
            out,
            "row {} {} {} {} {} {}",
            row.get::<i64, _>("id"),
            row.get::<String, _>("producer"),
            row.get::<String, _>("event_id"),
            row.get::<String, _>("channel"),
            row.get::<String, _>("state"),
            row.get::<String, _>("payload"),
        )
        .unwrap();
    }
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
    assert_golden("notification_api.golden", &out);
}

/// 一覧の created_at / updated_at は実行ごとに変わるので、期待値では固定の印に置き換える。
fn normalize_timestamps(body: &str) -> String {
    let mut out = body.to_string();
    for key in ["created_at", "updated_at"] {
        let needle = format!("\"{key}\":\"");
        let mut from = 0;
        while let Some(offset) = out[from..].find(&needle) {
            let value_start = from + offset + needle.len();
            let Some(value_len) = out[value_start..].find('"') else {
                break;
            };
            out.replace_range(value_start..value_start + value_len, "<ts>");
            from = value_start + "<ts>".len();
        }
    }
    out
}

/// 経路ごとの固定応答を返す上流。S3 と Slack の両方を兼ねる。
/// `files.completeUploadExternal` に届いた本文は、共有の内容として記録する。
async fn routed_upstream(
    routes: Vec<(&'static str, u16, &'static str, Vec<u8>)>,
) -> (
    String,
    tokio::task::JoinHandle<()>,
    std::sync::Arc<std::sync::Mutex<Vec<String>>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let base = endpoint.clone();
    let shares = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = shares.clone();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let routes = routes.clone();
            let base = base.clone();
            let recorded = recorded.clone();
            tokio::spawn(async move {
                let Some(request) = api_hub::testing::read_request(&mut socket).await else {
                    return;
                };
                let path = request.uri().split('?').next().unwrap().to_string();
                if path == "/files.completeUploadExternal" {
                    recorded
                        .lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(request.body_slice()).into_owned());
                }
                let (status, headers, body) = routes
                    .iter()
                    .find(|(prefix, ..)| path.starts_with(prefix))
                    .map(|(_, status, headers, body)| {
                        // 文字列の本文だけ、上流自身の URL を埋め込む。
                        let body = match std::str::from_utf8(body) {
                            Ok(text) => text.replace("<endpoint>", &base).into_bytes(),
                            Err(_) => body.clone(),
                        };
                        (*status, *headers, body)
                    })
                    .unwrap_or((599, "", Vec::new()));
                if status == 0 {
                    // 応答せずに切断する。
                    return;
                }
                let head = format!(
                    "HTTP/1.1 {status} Test\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = socket.write_all(&[head.into_bytes(), body].concat()).await;
            });
        }
    });
    (endpoint, task, shares)
}

/// 配送の結果として DB に残る内容を固定する。
#[tokio::test]
#[ignore = "requires isolated TEST_DATABASE_URL"]
async fn delivery_outcomes_match_golden() {
    use std::fmt::Write;
    let (pool, admin, schema) = isolated_pool().await;
    database::migrate(&pool).await.unwrap();
    let hash = "0123456789abcdef".repeat(4);
    let key = format!("hitomi-notifications/{hash}.png");
    let png = b"\x89PNG\r\n\x1a\nimage".to_vec();
    let ticket = br#"{"ok":true,"upload_url":"<endpoint>/upload/1","file_id":"F1"}"#.to_vec();
    let ok = br#"{"ok":true,"ts":"1.2"}"#.to_vec();
    let text = |body: &str| body.as_bytes().to_vec();
    let image = format!("/pdfs/{key}");
    let image: &'static str = Box::leak(image.into_boxed_str());
    // (ラベル, ファイル付きか, 送信前の試行回数, 経路ごとの応答)
    type Route = (&'static str, u16, &'static str, Vec<u8>);
    let scenarios: Vec<(&str, bool, i32, Vec<Route>)> = vec![
        (
            "text sent",
            false,
            0,
            vec![("/chat.postMessage", 200, "", ok.clone())],
        ),
        (
            "text 429",
            false,
            0,
            vec![("/chat.postMessage", 429, "Retry-After: 7\r\n", Vec::new())],
        ),
        (
            "text 429 at limit",
            false,
            7,
            vec![("/chat.postMessage", 429, "Retry-After: 7\r\n", Vec::new())],
        ),
        (
            "text disconnect",
            false,
            0,
            vec![("/chat.postMessage", 0, "", Vec::new())],
        ),
        (
            "file sent",
            true,
            0,
            vec![
                (image, 200, "", png.clone()),
                ("/files.getUploadURLExternal", 200, "", ticket.clone()),
                ("/upload/", 200, "", Vec::new()),
                ("/files.completeUploadExternal", 200, "", ok.clone()),
            ],
        ),
        (
            "file image missing",
            true,
            0,
            vec![(image, 404, "", Vec::new())],
        ),
        (
            "file storage error",
            true,
            0,
            vec![(image, 503, "", Vec::new())],
        ),
        (
            "file storage error at limit",
            true,
            7,
            vec![(image, 503, "", Vec::new())],
        ),
        (
            "file bad signature",
            true,
            0,
            vec![(image, 200, "", text("GIF89a"))],
        ),
        (
            "file ticket 429",
            true,
            0,
            vec![
                (image, 200, "", png.clone()),
                (
                    "/files.getUploadURLExternal",
                    429,
                    "Retry-After: 9\r\n",
                    Vec::new(),
                ),
            ],
        ),
        (
            "file ticket rejected",
            true,
            0,
            vec![
                (image, 200, "", png.clone()),
                (
                    "/files.getUploadURLExternal",
                    200,
                    "",
                    text(r#"{"ok":false,"error":"invalid_auth"}"#),
                ),
            ],
        ),
        (
            "file transfer rejected",
            true,
            0,
            vec![
                (image, 200, "", png.clone()),
                ("/files.getUploadURLExternal", 200, "", ticket.clone()),
                ("/upload/", 500, "", Vec::new()),
            ],
        ),
        (
            "file share 500",
            true,
            0,
            vec![
                (image, 200, "", png.clone()),
                ("/files.getUploadURLExternal", 200, "", ticket.clone()),
                ("/upload/", 200, "", Vec::new()),
                ("/files.completeUploadExternal", 500, "", Vec::new()),
            ],
        ),
        (
            "file share disconnect",
            true,
            0,
            vec![
                (image, 200, "", png.clone()),
                ("/files.getUploadURLExternal", 200, "", ticket.clone()),
                ("/upload/", 200, "", Vec::new()),
                ("/files.completeUploadExternal", 0, "", Vec::new()),
            ],
        ),
    ];
    let mut out = String::new();
    for (index, (label, with_file, attempts, routes)) in scenarios.into_iter().enumerate() {
        let (endpoint, server, shares) = routed_upstream(routes).await;
        let state = AppState {
            database: Some(pool.clone()),
            client: api_hub::http_client::new(),
            settings: Settings::for_test(&endpoint),
        };
        let item = Notification {
            producer: "golden".into(),
            event_id: format!("event-{index}"),
            channel: "C1".into(),
            text: "caption".into(),
            file: with_file.then(|| api_hub::notifications::NotificationFile {
                bucket: "pdfs".into(),
                key: key.clone(),
                name: "image.png".into(),
                content_type: "image/png".into(),
            }),
        };
        let id = notifications::enqueue(&pool, &item).await.unwrap().0;
        sqlx::query("UPDATE notifications SET attempts=$2 WHERE id=$1")
            .bind(id)
            .bind(attempts)
            .execute(&pool)
            .await
            .unwrap();
        assert!(notifications::deliver_one(&state).await.unwrap());
        server.abort();
        let row = sqlx::query("SELECT state,attempts,slack_ts,slack_file_id,last_error,round(EXTRACT(EPOCH FROM available_at-updated_at))::bigint AS delay,lease_until IS NULL AS released FROM notifications WHERE id=$1")
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
        let delay: i64 = row.get("delay");
        writeln!(
            out,
            "{label}: state={} attempts={} delay={} slack_ts={:?} slack_file_id={:?} last_error={:?} released={}",
            row.get::<String, _>("state"),
            row.get::<i32, _>("attempts"),
            if row.get::<String, _>("state") == "retry" { delay } else { 0 },
            row.get::<Option<String>, _>("slack_ts"),
            row.get::<Option<String>, _>("slack_file_id"),
            row.get::<Option<String>, _>("last_error"),
            row.get::<bool, _>("released"),
        )
        .unwrap();
        for body in shares.lock().unwrap().iter() {
            writeln!(out, "  share body={body}").unwrap();
        }
    }
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
    assert_golden("delivery_outcomes.golden", &out);
}
