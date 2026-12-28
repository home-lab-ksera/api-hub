//! 共有reqwest Clientの設定。HTTP接続・TLS・pool・本文streamはライブラリへ委譲する。
pub use reqwest::Client as HttpClient;
use std::time::Duration;

pub fn new() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .no_proxy()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(60))
        .pool_idle_timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(8)
        .build()
        .expect("valid HTTP client configuration")
}

/// SDKで署名したmethod/target/headersを変更せず、reqwestの要求を構築する。
pub fn request(
    client: &reqwest::Client,
    method: String,
    url: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    streaming: bool,
) -> reqwest::RequestBuilder {
    let method: reqwest::Method = method
        .parse()
        .expect("SDK/application selects a valid method");
    let unchanged = shiguredo_http11::uri::Uri::parse(&url)
        .ok()
        .zip(reqwest::Url::parse(&url).ok())
        .is_some_and(|(original, parsed)| {
            original.path() == parsed.path() && original.query() == parsed.query()
        });
    // URL正規化で別objectを指す要求は送信しない。
    let mut builder = client
        .request(
            method.clone(),
            if unchanged {
                url.as_str()
            } else {
                "invalid signed target"
            },
        )
        .timeout(Duration::from_secs(
            if streaming || method == reqwest::Method::PUT {
                3600
            } else {
                60
            },
        ));
    for (name, value) in headers {
        builder = builder.header(name, value);
    }
    builder.body(body)
}
pub fn headers(response: &reqwest::Response) -> Vec<(String, String)> {
    response
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|value| (name.to_string(), value.to_owned()))
        })
        .collect()
}

/// 名前の大文字小文字を区別せずにヘッダーを探し、最初の値を返す。
pub fn find_header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(header, _)| header.eq_ignore_ascii_case(name))
        .map(|(_, value)| value.as_str())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_keeps_signed_url_headers_and_body() {
        let client = new();
        let request = request(
            &client,
            "POST".into(),
            "https://example.com/a?x=1".into(),
            vec![("X-Test".into(), "1".into())],
            b"body".to_vec(),
            false,
        )
        .build()
        .unwrap();
        assert_eq!(request.method(), reqwest::Method::POST);
        assert_eq!(request.url().as_str(), "https://example.com/a?x=1");
        assert_eq!(request.headers()["x-test"], "1");
        assert_eq!(
            request.body().and_then(|b| b.as_bytes()),
            Some(b"body".as_slice())
        );
    }

    #[test]
    fn request_rejects_urls_that_normalization_changes() {
        let client = new();
        for url in [
            "https://example.com/a/../b?x=1",
            "https://example.com/a b?x=1",
        ] {
            assert!(
                request(&client, "GET".into(), url.into(), vec![], vec![], false)
                    .build()
                    .is_err(),
                "{url}"
            );
        }
        assert!(
            request(
                &client,
                "GET".into(),
                "https://example.com/a".into(),
                vec![],
                vec![],
                false
            )
            .build()
            .is_ok()
        );
    }

    #[test]
    fn find_header_is_case_insensitive() {
        let headers = vec![
            ("Content-Type".into(), "a".into()),
            ("content-type".into(), "b".into()),
        ];
        assert_eq!(find_header(&headers, "CONTENT-TYPE"), Some("a"));
        assert_eq!(find_header(&headers, "missing"), None);
    }
}
