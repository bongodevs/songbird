use super::*;
use crate::{
    constants::test_data::{HTTP_OPUS_TARGET, HTTP_TARGET, HTTP_WEBM_TARGET},
    input::input_tests::*,
};

#[tokio::test]
#[ntest::timeout(10_000)]
async fn http_track_plays() {
    track_plays_mixed(|| HttpRequest::new(Client::new(), HTTP_TARGET.into())).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn http_forward_seek_correct() {
    forward_seek_correct(|| HttpRequest::new(Client::new(), HTTP_TARGET.into())).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn http_backward_seek_correct() {
    backward_seek_correct(|| HttpRequest::new(Client::new(), HTTP_TARGET.into())).await;
}

// NOTE: this covers youtube audio in a non-copyright-violating way, since
// those depend on an HttpRequest internally anyhow.
#[tokio::test]
#[ntest::timeout(10_000)]
async fn http_opus_track_plays() {
    track_plays_passthrough(|| HttpRequest::new(Client::new(), HTTP_OPUS_TARGET.into())).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn http_opus_forward_seek_correct() {
    forward_seek_correct(|| HttpRequest::new(Client::new(), HTTP_OPUS_TARGET.into())).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn http_opus_backward_seek_correct() {
    backward_seek_correct(|| HttpRequest::new(Client::new(), HTTP_OPUS_TARGET.into())).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn http_webm_track_plays() {
    track_plays_passthrough(|| HttpRequest::new(Client::new(), HTTP_WEBM_TARGET.into())).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn http_webm_forward_seek_correct() {
    forward_seek_correct(|| HttpRequest::new(Client::new(), HTTP_WEBM_TARGET.into())).await;
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn http_webm_backward_seek_correct() {
    backward_seek_correct(|| HttpRequest::new(Client::new(), HTTP_WEBM_TARGET.into())).await;
}

/// Serves `len` bytes with range support and counts the requests made.
async fn range_server(len: usize) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::{atomic::Ordering, Arc};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/", listener.local_addr().unwrap());
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = Arc::clone(&hits);
    tokio::spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            count.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut request = [0; 2048];
                let n = socket.read(&mut request).await.unwrap();
                let start = String::from_utf8_lossy(&request[..n])
                    .to_ascii_lowercase()
                    .split("range: bytes=")
                    .nth(1)
                    .and_then(|r| r.split('-').next()?.parse::<usize>().ok());
                let body: Vec<u8> = (start.unwrap_or(0)..len).map(|i| i as u8).collect();
                let head = match start {
                    Some(start) => format!(
                        "HTTP/1.1 206 Partial Content\r\ncontent-range: bytes {start}-{}/{len}\r\n",
                        len - 1
                    ),
                    None => "HTTP/1.1 200 OK\r\naccept-ranges: bytes\r\n".into(),
                };
                let head = format!(
                    "{head}content-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                drop(socket.write_all(head.as_bytes()).await);
                drop(socket.write_all(&body).await);
            });
        }
    });
    (url, hits)
}

async fn seek_and_read(target: u64) -> (u8, usize) {
    use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

    let (url, hits) = range_server(2 * 1024 * 1024).await;
    let request = HttpRequest::new(Client::new(), url);
    let mut stream = request.create_stream(None, None).await.unwrap();
    assert_eq!(stream.seek(SeekFrom::Start(target)).await.unwrap(), target);
    let byte = stream.read_u8().await.unwrap();
    (byte, hits.load(std::sync::atomic::Ordering::SeqCst))
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn short_forward_seek_reuses_the_response() {
    assert_eq!(seek_and_read(100_003).await, (100_003u64 as u8, 1));
}

#[tokio::test]
#[ntest::timeout(10_000)]
async fn long_forward_seek_requests_a_range() {
    assert_eq!(seek_and_read(1_500_007).await, (1_500_007u64 as u8, 2));
}
