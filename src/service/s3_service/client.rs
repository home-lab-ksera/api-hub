//! S3 クライアントの生成、要求の実行、エラーの変換。

use super::*;

pub fn decode_base64_payload(payload: &str) -> Result<Vec<u8>, ApiError> {
    BASE64_STANDARD
        .decode(payload)
        .map_err(|_| ApiError::BadRequest("Failed to decode base64 data".to_string()))
}

pub(super) fn create_s3_client(settings: &Settings) -> Result<Client, ApiError> {
    let credentials = shiguredo_s3::Credentials::new(
        settings.s3_access_key_id.clone(),
        settings.s3_secret_access_key.clone(),
        settings.s3_session_token.clone(),
        None,
        "api-hub",
    );

    let mut config_builder = shiguredo_s3::Config::builder()
        .region(settings.s3_region.clone())
        .credentials_provider(credentials)
        .force_path_style(settings.s3_use_path_style);
    if let Some(endpoint) = &settings.s3_endpoint {
        config_builder = config_builder.endpoint(endpoint.clone());
    }

    let config = config_builder
        .build()
        .map_err(map_s3_input_error_to_api_error)?;

    Ok(Client::from_conf(config))
}

/// shiguredo_s3 の RequestBody を、api-hub の HTTP クライアントに渡すバイト列にする。
pub(super) fn request_body_bytes(body: RequestBody) -> Result<Vec<u8>, ApiError> {
    match body {
        RequestBody::Empty => Ok(Vec::new()),
        RequestBody::Bytes(bytes) => Ok(bytes),
        RequestBody::Stream(_) => Err(ApiError::InternalServerError(
            "S3 streaming request body is not supported".to_string(),
        )),
    }
}

/// 組み立てた要求を送り、SDK の parser で応答を読む。
pub(super) async fn send<T>(
    http_client: &HttpClient,
    request: Result<S3Request, shiguredo_s3::Error>,
    parse: impl FnOnce(&S3Response) -> Result<T, shiguredo_s3::Error>,
) -> Result<T, ApiError> {
    let request = request.map_err(map_s3_input_error_to_api_error)?;
    let response = execute_s3(http_client, request).await?;
    parse(&response).map_err(map_s3_runtime_error_to_api_error)
}

pub(super) async fn execute_s3(
    http_client: &HttpClient,
    request: S3Request,
) -> Result<S3Response, ApiError> {
    let url = build_s3_url(&request)?;
    let body = request_body_bytes(request.body)?;
    let response = crate::http_client::request(
        http_client,
        request.method,
        url,
        request.headers,
        body,
        false,
    )
    .send()
    .await
    .map_err(|e| ApiError::InternalServerError(format!("S3 HTTP request failed: {e}")))?;

    Ok(S3Response {
        status_code: response.status().as_u16(),
        headers: crate::http_client::headers(&response),
        body: response
            .bytes()
            .await
            .map_err(|e| ApiError::InternalServerError(format!("S3 body failed: {e}")))?
            .to_vec(),
    })
}

pub(super) fn build_s3_url(request: &S3Request) -> Result<String, ApiError> {
    let scheme = if request.https { "https" } else { "http" };
    let uri = if request.uri.starts_with('/') {
        request.uri.as_str().to_owned()
    } else {
        format!("/{}", request.uri)
    };
    let url = format!("{scheme}://{}:{}{}", request.host, request.port, uri);

    shiguredo_http11::uri::Uri::parse(&url)
        .map(|_| url)
        .map_err(|e| ApiError::InternalServerError(format!("Invalid S3 URL: {e}")))
}

pub(super) fn map_s3_input_error_to_api_error(error: shiguredo_s3::Error) -> ApiError {
    match error {
        shiguredo_s3::Error::InvalidInput(message) => ApiError::BadRequest(message),
        other => ApiError::InternalServerError(other.to_string()),
    }
}

pub(super) fn map_s3_runtime_error_to_api_error(error: shiguredo_s3::Error) -> ApiError {
    ApiError::InternalServerError(error.to_string())
}

pub(super) fn encode_copy_component(value: &str) -> String {
    let mut encoded = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            encoded.push(byte as char);
        } else {
            use std::fmt::Write;
            write!(&mut encoded, "%{byte:02X}").unwrap();
        }
    }
    encoded
}
