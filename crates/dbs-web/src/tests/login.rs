//! `login` tests.

use super::*;

/// The browser flow: bearer-authenticated login installs the cookie,
/// which alone (as `EventSource`/`<img>` send it) then reaches a
/// stream route that answers 401 without it.
#[tokio::test]
async fn login_cookie_authenticates_an_event_stream_request() {
    let router = router(Some("secret".to_string()), {
        let mut opts = test_opts();
        opts.public_origin = Some("https://dbs.example.com".parse().unwrap());
        opts
    });
    let get = |cookie: Option<String>| {
        let mut b = Request::builder()
            .uri("/api/backup/999/stream")
            .header(header::HOST, "127.0.0.1:8000");
        if let Some(c) = cookie {
            b = b.header(header::COOKIE, c);
        }
        b.body(Body::empty()).unwrap()
    };
    let res = router.clone().oneshot(get(None)).await.unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);

    let login = Request::builder()
        .method("POST")
        .uri("/api/login")
        .header(header::HOST, "127.0.0.1:8000")
        .header(header::AUTHORIZATION, "Bearer secret")
        .body(Body::empty())
        .unwrap();
    let res = router.clone().oneshot(login).await.unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let set_cookie = res.headers()[header::SET_COOKIE].to_str().unwrap();
    assert!(set_cookie.contains("Secure"), "{set_cookie}");
    let cookie = set_cookie.split(';').next().unwrap().to_string();

    // Authenticated: reaches the handler, which has no such job.
    let res = router.oneshot(get(Some(cookie))).await.unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn api_requests_require_the_token_when_one_is_configured() {
    let response = router(Some("secret".to_string()), test_opts())
        .oneshot(
            Request::builder()
                .uri("/api/status")
                .header(header::HOST, "127.0.0.1")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}
