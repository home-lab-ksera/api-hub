//! 先頭バイトによるファイル形式の確認。Content-Type だけを信用しないために使う。

pub fn is_pdf(data: &[u8]) -> bool {
    data.starts_with(b"%PDF-")
}

pub fn is_png(data: &[u8]) -> bool {
    data.starts_with(b"\x89PNG\r\n\x1a\n")
}

pub fn is_jpeg(data: &[u8]) -> bool {
    data.starts_with(b"\xff\xd8\xff")
}

pub fn is_gif(data: &[u8]) -> bool {
    data.starts_with(b"GIF87a") || data.starts_with(b"GIF89a")
}

pub fn is_webp(data: &[u8]) -> bool {
    data.len() >= 12 && &data[0..4] == b"RIFF" && &data[8..12] == b"WEBP"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checks_file_signatures() {
        assert!(is_pdf(b"%PDF-1.7"));
        assert!(!is_pdf(b"%PDF"));
        assert!(!is_pdf(b"<html>"));
        assert!(is_png(b"\x89PNG\r\n\x1a\nrest"));
        assert!(!is_png(b"\x89PNG\r\n\x1a"));
        assert!(is_jpeg(b"\xff\xd8\xff\xe0"));
        assert!(!is_jpeg(b"\xff\xd8"));
        assert!(is_gif(b"GIF87a"));
        assert!(is_gif(b"GIF89a"));
        assert!(!is_gif(b"GIF88a"));
        let mut webp = b"RIFF\x00\x00\x00\x00WEBP".to_vec();
        assert!(is_webp(&webp));
        assert!(!is_webp(&webp[..11]));
        webp[0] = b'X';
        assert!(!is_webp(&webp));
        webp[0] = b'R';
        webp[8] = b'X';
        assert!(!is_webp(&webp));
    }
}
