use worker::*;

#[event(fetch)]
async fn fetch(mut request: Request, env: Env, _ctx: Context) -> Result<Response> {
    let archive = env.bucket("ARCHIVE")?;
    if request.method() == Method::Put {
        archive
            .put("rust-probe", request.bytes().await?)
            .execute()
            .await?;
        return Response::empty();
    }
    let Some(value) = archive.get("rust-probe").execute().await? else {
        return Response::error("Missing", 404);
    };
    Response::from_bytes(value.body().unwrap().bytes().await?)
}
