// Serve the published edition without exposing raw captures on application routes.
export default {
  async fetch(request, env) {
    if (!["GET","HEAD"].includes(request.method))
      return new Response(null, {status:405, headers:{Allow:"GET, HEAD"}});
    let path;
    try { path = decodeURIComponent(new URL(request.url).pathname); }
    catch { return new Response(null,{status:400}); }
    if (path.endsWith("/")) path += "index.html";
    const key = "public" + path;
    const object = request.method === "HEAD"
      ? await env.ARCHIVE.head(key)
      : await env.ARCHIVE.get(key);
    if (!object) return new Response(null,{status:404});
    const headers = new Headers();
    object.writeHttpMetadata(headers);
    headers.set("ETag",object.httpEtag);
    if (request.headers.get("If-None-Match") === object.httpEtag)
      return new Response(null,{status:304,headers});
    headers.set("Content-Length",String(object.size));
    return new Response(object.body ?? null,{headers});
  }
};
