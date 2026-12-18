use super::*;
use object_store::{
    ObjectStore,
    aws::{AmazonS3, AmazonS3Builder},
    path::Path,
};

fn client(t: &Twin) -> AmazonS3 {
    AmazonS3Builder::new()
        .with_bucket_name("tinyflare")
        .with_region("auto")
        .with_endpoint(format!("{}/cdn-cgi/local/r2/s3", t.origin))
        .with_access_key_id("tinyflare-dev")
        .with_secret_access_key(SECRET)
        .with_allow_http(true)
        .build()
        .unwrap()
}

#[test]
fn rust_object_store_and_worker_share_binary_archive() {
    let mut t = Twin::start(
        &[],
        &[(
            "archive.js",
            r#"
    export default { async fetch(r,e) {
        const obj=await e.ARCHIVE.get("captures/year=2026/València raw.bin");
        return new Response(obj.body);
    }}"#,
        )],
    );
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let key = Path::parse("captures/year=2026/València raw.bin").unwrap();
    let payload = vec![0, 255, 1, 2, 0, 9];
    io.block_on(async {
        client(&t).put(&key, payload.clone().into()).await.unwrap();
    });
    t.restart();
    assert_eq!(
        send(t.request(Method::GET, "/"), 200)
            .bytes()
            .unwrap()
            .as_ref(),
        payload
    );
    io.block_on(async {
        let store = client(&t);
        let head = store.head(&key).await.unwrap();
        assert_eq!(head.size, 6);
        assert!(head.e_tag.is_some());
        assert_eq!(
            store.get_range(&key, 1..4).await.unwrap().as_ref(),
            &payload[1..4]
        );
        assert_eq!(
            store
                .get(&key)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            payload
        );
        let result = store
            .list_with_delimiter(Some(&Path::parse("captures/year=2026").unwrap()))
            .await
            .unwrap();
        assert_eq!(result.objects[0].location, key);
        store.delete(&key).await.unwrap();
        assert!(matches!(
            store.head(&key).await,
            Err(object_store::Error::NotFound { .. })
        ));
    });
}

#[test]
fn sdk_multipart_copy_and_abort() {
    let mut t = Twin::start(&[], &[]);
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let key = Path::from("captures/month.parquet");
    let copy = Path::from("backup/month.parquet");
    io.block_on(async {
        let store = client(&t);
        let mut upload = store.put_multipart(&key).await.unwrap();
        upload
            .put_part(vec![13u8; 5 * 1024 * 1024].into())
            .await
            .unwrap();
        upload.put_part(vec![0u8, 255, 11].into()).await.unwrap();
        upload.complete().await.unwrap();
        store.copy(&key, &copy).await.unwrap();
        let mut retry = store.put_multipart(&key).await.unwrap();
        retry.put_part(vec![22u8].into()).await.unwrap();
        retry.abort().await.unwrap();
    });
    t.restart();
    io.block_on(async {
        let store = client(&t);
        for path in [key, copy] {
            let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            assert_eq!(bytes.len(), 5 * 1024 * 1024 + 3);
            assert!(bytes[..bytes.len() - 3].iter().all(|b| *b == 13));
            assert_eq!(&bytes[bytes.len() - 3..], &[0, 255, 11]);
        }
    });
}
