use super::{delete_objects_input, list_objects_v2_input, parse_body, presigned_object_input};
use crate::http_client::find_header;

/// `null` は省略と同じに扱い、省略時の値を入れる。
#[test]
fn null_optionals_are_treated_as_omitted() {
    let delete = parse_body(
        br#"{"bucket":"pdfs","objects":[{"key":"a","version_id":null},{"key":"b"}],"quiet":null}"#,
        delete_objects_input,
    )
    .unwrap();
    assert_eq!(delete.objects[0].version_id, None);
    assert_eq!(delete.objects[1].version_id, None);
    assert!(!delete.quiet);

    let list = parse_body(
        br#"{"bucket":"pdfs","prefix":null,"max_keys":null}"#,
        list_objects_v2_input,
    )
    .unwrap();
    assert_eq!((list.prefix, list.max_keys), (None, None));

    let presigned = parse_body(
        br#"{"bucket":"pdfs","key":"a.pdf","expires_in_secs":null}"#,
        presigned_object_input,
    )
    .unwrap();
    assert_eq!(presigned.expires_in_secs, 900);
}

#[test]
fn preview_never_renders_stored_documents_in_the_api_origin() {
    use super::build_preview_response_headers;
    let source = |content_type: &str| vec![("Content-Type".to_string(), content_type.to_string())];

    for content_type in [
        "text/html; charset=utf-8",
        "image/svg+xml",
        "application/xhtml+xml",
        "text/plain",
    ] {
        let headers = build_preview_response_headers(&source(content_type), "a/page", 200);
        assert_eq!(
            find_header(&headers, "content-disposition"),
            Some("attachment")
        );
        assert_eq!(
            find_header(&headers, "content-security-policy"),
            Some("sandbox; default-src 'none'")
        );
        assert_eq!(
            find_header(&headers, "x-content-type-options"),
            Some("nosniff")
        );
    }
    // Content-Type がない本文も、ブラウザーに種類を推測させない。
    let headers = build_preview_response_headers(&[], "a/page", 200);
    assert_eq!(
        find_header(&headers, "content-type"),
        Some("application/octet-stream")
    );
    assert_eq!(
        find_header(&headers, "content-disposition"),
        Some("attachment")
    );

    // viewer が表示する形式はそのまま表示できる。
    for (content_type, key) in [
        ("image/jpeg", "hitomi/a_prev.jpg"),
        ("video/mp4", "videos/a.mp4"),
        ("application/pdf", "hitomi/a.pdf"),
    ] {
        for status in [200, 206] {
            let headers = build_preview_response_headers(&source(content_type), key, status);
            assert_ne!(
                find_header(&headers, "content-disposition"),
                Some("attachment")
            );
            assert_eq!(find_header(&headers, "content-security-policy"), None);
            assert_eq!(
                find_header(&headers, "x-content-type-options"),
                Some("nosniff")
            );
        }
    }
    // 304 は保存済み応答の表示方法を変えない。
    let headers = build_preview_response_headers(&[], "hitomi/a_prev.jpg", 304);
    assert_eq!(find_header(&headers, "content-disposition"), None);
    assert_eq!(find_header(&headers, "content-type"), None);
}

mod presign_tests {
    use super::super::{browser_presign, is_camera_recording_key};
    use crate::config::settings::Settings;
    use crate::config::state::AppState;

    fn state() -> AppState {
        AppState {
            settings: Settings::for_test("http://127.0.0.1:1"),
            client: crate::http_client::new(),
            database: None,
        }
    }

    #[test]
    fn camera_keys_have_the_expected_shape() {
        assert!(is_camera_recording_key(
            "camera/2026/11/24/1795-s-000000001.mp4"
        ));
        assert!(is_camera_recording_key("cam-1/2026/11/24/a.mp4"));
        for bad in [
            "camera/2026/11/24/x.mp4/",
            "camera/2026/11/24/.mp4",
            "camera/2026/11/24/x.mov",
            "camera/2026/11/24/x.mp4/extra",
            "camera/2026/1/24/x.mp4",
            "camera/2026/11/240/x.mp4",
            "camera/2026/11/2a/x.mp4",
            "cam/era/2026/11/24/x.mp4",
            "/2026/11/24/x.mp4",
            "ca mera/2026/11/24/x.mp4",
        ] {
            assert!(!is_camera_recording_key(bad), "{bad}");
        }
    }

    #[test]
    fn browser_presign_enforces_the_viewer_allowlist() {
        let state = state();
        for (bucket, key) in [
            ("pdfs", "hitomi/2026/11/24/1.pdf"),
            ("pdfs", "hitomi/2026/11/24/1_prev.jpg"),
            ("pdfs", "videos/2026/11/24/1.mp4"),
            ("pdfs", "uploads/1.pdf"),
            ("pdfs", "uploads/1_prev.jpg"),
            ("pdfs", "uploads/1.mp4"),
            ("pdfs-saved", "hitomi/1.pdf"),
            ("pdfs-saved", "uploads/1.mp4"),
            ("home-camera-recordings", "camera/2026/11/24/1-s-1.mp4"),
        ] {
            let body = nojson::object(|f| {
                f.member("bucket", bucket)?;
                f.member("key", key)
            })
            .to_string();
            assert!(
                browser_presign(&state, body.as_bytes()).unwrap().is_none(),
                "{bucket} {key}"
            );
        }
        for (bucket, key) in [
            ("pdfs", "hitomi/1.mp4"),
            ("pdfs", "hitomi/1.txt"),
            ("pdfs", "uploads/1.txt"),
            ("pdfs", "other/1.pdf"),
            ("pdfs", "hitomi/../1.pdf"),
            ("pdfs", "hitomi/./1.pdf"),
            ("pdfs", "hitomi//1.pdf"),
            ("pdfs", "hitomi/1\r.pdf"),
            ("pdfs", "hitomi/1\\x.pdf"),
            ("pdfs-saved", "other/1.pdf"),
            ("other", "hitomi/1.pdf"),
            ("home-camera-recordings", "camera/2026/11/24/1-s-1.mov"),
            ("home-camera-recordings", "cam/era/2026/11/24/1-s-1.mp4"),
        ] {
            let body = nojson::object(|f| {
                f.member("bucket", bucket)?;
                f.member("key", key)
            })
            .to_string();
            assert!(
                browser_presign(&state, body.as_bytes()).is_err(),
                "{bucket} {key}"
            );
        }
        assert!(browser_presign(&state, b"not json").is_err());
        let body = r#"{"bucket":"pdfs","key":"hitomi/1.pdf"}"#;
        let mut with_endpoint = state.clone();
        with_endpoint.settings.s3_browser_endpoint = Some("https://s3.example".into());
        assert!(
            browser_presign(&with_endpoint, body.as_bytes())
                .unwrap()
                .is_some()
        );
        for endpoint in [
            "http://s3.example",
            "https://s3.example/path",
            "https://user@s3.example",
            "https://s3.example?x=1",
            "https://s3.example#f",
        ] {
            let mut bad = state.clone();
            bad.settings.s3_browser_endpoint = Some(endpoint.into());
            assert!(
                browser_presign(&bad, body.as_bytes()).is_err(),
                "{endpoint}"
            );
        }
    }
}
