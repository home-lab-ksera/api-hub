use super::worker::{Outcome, State};
use super::{Canonical, KnownFields};
use crate::service::slack_service::{SlackClient, SlackReplyBody, retry_after_secs};
use crate::{
    config::state::AppState,
    service::s3_service::{self, ProxyObjectStreamInput},
};
use nojson::{DisplayJson, JsonFormatter, RawJsonValue};
use sqlx::PgPool;

#[derive(Debug)]
pub struct NotificationFile {
    pub bucket: String,
    pub key: String,
    pub name: String,
    pub content_type: String,
}
impl NotificationFile {
    /// 以前の serde の構造体と同じく、既知のキーの重複・型の誤り・欠落は拒否し、未知のキーは無視する。
    pub fn from_json(value: RawJsonValue<'_, '_>) -> Option<Self> {
        let mut fields = KnownFields::new(&["bucket", "key", "name", "content_type"]);
        for (key, value) in value.to_object().ok()? {
            fields.insert(&key.to_unquoted_string_str().ok()?, value)?;
        }
        Some(Self {
            bucket: fields.string("bucket")?,
            key: fields.string("key")?,
            name: fields.string("name")?,
            content_type: fields.string("content_type")?,
        })
    }

    /// 不正なら理由を返す。
    pub fn validate(&self) -> Result<(), &'static str> {
        let leaf = self.key.strip_prefix("hitomi-notifications/").unwrap_or("");
        let Some((hash, extension)) = leaf.rsplit_once('.') else {
            return Err("invalid notification file key");
        };
        if self.bucket != "pdfs"
            || hash.len() != 64
            || !hash.bytes().all(|b| b.is_ascii_hexdigit())
            || !matches!(
                (extension, self.content_type.as_str()),
                ("jpg", "image/jpeg") | ("png", "image/png")
            )
            || self.name.is_empty()
            || self.name.len() > 128
            || self.name.contains(['\r', '\n', '/', '\\'])
        {
            return Err("invalid notification file reference");
        }
        Ok(())
    }
}

impl DisplayJson for NotificationFile {
    fn fmt(&self, f: &mut JsonFormatter<'_, '_>) -> std::fmt::Result {
        f.object(|f| {
            f.member("bucket", &self.bucket)?;
            f.member("key", &self.key)?;
            f.member("name", &self.name)?;
            f.member("content_type", &self.content_type)
        })
    }
}

pub enum FileError {
    Retry(i64, &'static str),
    Failed(&'static str),
    Uncertain(&'static str),
}
impl FileError {
    pub(super) fn into_outcome(self) -> Outcome {
        match self {
            Self::Retry(delay, message) => Outcome::with_error(State::Retry, delay, message),
            Self::Failed(message) => Outcome::with_error(State::Failed, 0, message),
            Self::Uncertain(message) => Outcome::with_error(State::Uncertain, 0, message),
        }
    }
}

pub async fn deliver(
    state: &AppState,
    pool: &PgPool,
    id: i64,
    claim: &str,
    payload: RawJsonValue<'_, '_>,
    share_started: &mut bool,
) -> Result<reqwest::Response, FileError> {
    let member = |name: &str| payload.to_member(name).ok().and_then(|m| m.optional());
    let file = member("file")
        .and_then(NotificationFile::from_json)
        .ok_or(FileError::Failed("invalid stored file reference"))?;
    file.validate()
        .map_err(|_| FileError::Failed("invalid stored file reference"))?;
    let mut response = s3_service::get_object_proxy_stream(
        &state.client,
        &state.settings,
        ProxyObjectStreamInput {
            bucket: file.bucket,
            key: file.key,
            range: None,
            if_match: None,
            if_none_match: None,
            if_modified_since: None,
            if_unmodified_since: None,
        },
    )
    .await
    .map_err(|_| FileError::Retry(60, "image storage unavailable"))?;
    if response.status().as_u16() == 404 {
        return Err(FileError::Failed("notification image expired or missing"));
    }
    if response.status().as_u16() != 200 {
        return Err(FileError::Retry(60, "image storage unavailable"));
    }
    let mut data = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| FileError::Retry(60, "image read failed"))?
    {
        if data.len() + chunk.len() > 2 * 1024 * 1024 {
            return Err(FileError::Failed("notification image exceeds 2 MiB"));
        }
        data.extend_from_slice(&chunk);
    }
    let valid = if file.content_type == "image/jpeg" {
        crate::media::is_jpeg(&data)
    } else {
        crate::media::is_png(&data)
    };
    if !valid {
        return Err(FileError::Failed("notification image signature invalid"));
    }
    let slack = SlackClient::new(&state.client, &state.settings);
    let reply = slack
        .get_upload_url(&file.name, data.len())
        .send()
        .await
        .map_err(|_| FileError::Retry(60, "Slack upload preparation failed"))?;
    if reply.status().as_u16() == 429 {
        let retry_after = reply
            .headers()
            .get("retry-after")
            .and_then(|value| value.to_str().ok());
        return Err(FileError::Retry(
            retry_after_secs(retry_after),
            "Slack rate limited",
        ));
    }
    if reply.status().as_u16() >= 500 {
        return Err(FileError::Retry(60, "Slack upload preparation unavailable"));
    }
    let ticket_status = reply.status().as_u16();
    let ticket = reply
        .bytes()
        .await
        .ok()
        .and_then(|body| SlackReplyBody::parse(&body))
        .ok_or(FileError::Retry(60, "invalid upload ticket response"))?;
    if !(200..300).contains(&ticket_status) || ticket.ok != Some(true) {
        return Err(FileError::Failed("Slack rejected upload ticket"));
    }
    let url = ticket
        .upload_url
        .ok_or(FileError::Failed("upload URL missing"))?;
    let file_id = ticket.file_id.ok_or(FileError::Failed("file ID missing"))?;
    let upload = slack
        .upload_content(url, data)
        .send()
        .await
        .map_err(|_| FileError::Retry(60, "Slack file transfer failed"))?;
    if !(200..300).contains(&upload.status().as_u16()) {
        return Err(FileError::Retry(60, "Slack file transfer rejected"));
    }
    upload
        .bytes()
        .await
        .map_err(|_| FileError::Retry(60, "Slack file transfer incomplete"))?;
    // channelへの共有前にfile IDを記録する。completeの応答不明は自動で再共有しない。
    let saved=sqlx::query("UPDATE notifications SET slack_file_id=$3 WHERE id=$1 AND claim_token=$2::uuid AND state='sending'").bind(id).bind(claim).bind(&file_id).execute(pool).await.map_err(|_|FileError::Retry(60,"file ID persistence failed"))?;
    if saved.rows_affected() != 1 {
        return Err(FileError::Failed("notification lease lost"));
    }
    *share_started = true;
    // ここからの通信失敗は共通の結果不明判定へ渡す。
    match slack
        .post_json(
            "files.completeUploadExternal",
            "application/json",
            complete_body(&file_id, &file.name, member("channel"), member("text")),
        )
        .send()
        .await
    {
        Ok(reply) => Ok(reply),
        Err(_) => Err(FileError::Uncertain("Slack share response lost")),
    }
}

/// `files.completeUploadExternal` の本文。キーは以前の serde_json の出力と同じ昇順。
/// channel と text は保存済みの payload の値をそのまま渡し、欠けていれば `null` にする。
fn complete_body(
    file_id: &str,
    title: &str,
    channel: Option<RawJsonValue<'_, '_>>,
    text: Option<RawJsonValue<'_, '_>>,
) -> Vec<u8> {
    nojson::json(|f| {
        f.object(|f| {
            f.member("channel_id", channel.map(Canonical))?;
            f.member(
                "files",
                nojson::array(|f| {
                    f.element(nojson::object(|f| {
                        f.member("id", file_id)?;
                        f.member("title", title)
                    }))
                }),
            )?;
            f.member("initial_comment", text.map(Canonical))
        })
    })
    .to_string()
    .into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use nojson::RawJson;

    fn valid_file() -> NotificationFile {
        NotificationFile {
            bucket: "pdfs".into(),
            key: format!("hitomi-notifications/{}.jpg", "a".repeat(64)),
            name: "a.jpg".into(),
            content_type: "image/jpeg".into(),
        }
    }

    #[test]
    fn validate_checks_every_part_of_the_reference() {
        assert!(valid_file().validate().is_ok());
        let mut png = valid_file();
        png.key = format!("hitomi-notifications/{}.png", "b".repeat(64));
        png.content_type = "image/png".into();
        assert!(png.validate().is_ok());

        for mutate in [
            (|f: &mut NotificationFile| f.bucket = "other".into()) as fn(&mut NotificationFile),
            |f| f.key = "x.jpg".into(),
            |f| f.key = format!("hitomi-notifications/{}.jpg", "a".repeat(63)),
            |f| f.key = format!("hitomi-notifications/{}z.jpg", "a".repeat(63)),
            |f| f.key = format!("hitomi-notifications/{}.gif", "a".repeat(64)),
            |f| f.content_type = "image/png".into(),
            |f| f.name = String::new(),
            |f| f.name = "a".repeat(129),
            |f| f.name = "a\nb".into(),
            |f| f.name = "a/b".into(),
            |f| f.name = "a\\b".into(),
        ] {
            let mut file = valid_file();
            mutate(&mut file);
            assert!(file.validate().is_err(), "{file:?}");
        }
        let mut file = valid_file();
        file.name = "a".repeat(128);
        assert!(file.validate().is_ok());
    }

    #[test]
    fn complete_body_keeps_raw_channel_and_text() {
        let raw = RawJson::parse(r#"{"channel":"C1","text":"hi\n<&>","other":1}"#).unwrap();
        let member = |name| raw.value().to_member(name).ok().and_then(|m| m.optional());
        let body = complete_body("F1", "a.jpg", member("channel"), member("text"));
        assert_eq!(
            String::from_utf8(body).unwrap(),
            r#"{"channel_id":"C1","files":[{"id":"F1","title":"a.jpg"}],"initial_comment":"hi\n<&>"}"#
        );
        let body = complete_body("F1", "a.jpg", None, None);
        assert_eq!(
            String::from_utf8(body).unwrap(),
            r#"{"channel_id":null,"files":[{"id":"F1","title":"a.jpg"}],"initial_comment":null}"#
        );
        let raw = RawJson::parse(r#"{"channel":{"b":1,"a":2}}"#).unwrap();
        let channel = raw
            .value()
            .to_member("channel")
            .ok()
            .and_then(|m| m.optional());
        let body = complete_body("F1", "a.jpg", channel, None);
        assert!(
            String::from_utf8(body)
                .unwrap()
                .starts_with(r#"{"channel_id":{"a":2,"b":1},"#)
        );
    }

    #[test]
    fn file_errors_map_to_retry_failed_and_uncertain_outcomes() {
        assert_eq!(
            FileError::Retry(60, "retry").into_outcome(),
            Outcome::with_error(State::Retry, 60, "retry")
        );
        assert_eq!(
            FileError::Failed("failed").into_outcome(),
            Outcome::with_error(State::Failed, 0, "failed")
        );
        assert_eq!(
            FileError::Uncertain("uncertain").into_outcome(),
            Outcome::with_error(State::Uncertain, 0, "uncertain")
        );
    }
}
