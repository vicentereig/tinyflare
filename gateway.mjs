function decodeMessage({id, attempts, timestamp_ms, content_type, body}) {
  const bytes = Uint8Array.from(atob(body), c => c.charCodeAt(0));
  const message = {id, attempts, timestamp: new Date(timestamp_ms)};
  switch (content_type) {
    case "v8": message.serializedBody = bytes; break;
    case "bytes": message.body = bytes.buffer; break;
    case "text": message.body = new TextDecoder().decode(bytes); break;
    case "json": message.body = JSON.parse(new TextDecoder().decode(bytes)); break;
    default: throw new Error("Unknown queue content type");
  }
  return message;
}

export default {
  async fetch(req, env) {
    const {pathname,searchParams} = new URL(req.url);
    if (pathname === "/__tinyflare/deliver") {
      if (req.headers.get("authorization") !== env.DELIVERY_KEY) return new Response(null,{status:403});
      const {queue, messages, metrics} = await req.json();
      const result = await env.APP.queue(queue, messages.map(decodeMessage), {metrics});
      return Response.json(result);
    }
    if (env.SERVICES && pathname.startsWith("/basin/")) return env.SERVICES.fetch(req);
    if (pathname === "/cdn-cgi/local/scheduled") {
      if (!env.SERVICES && req.headers.get("authorization") !== env.DELIVERY_KEY) return new Response(null,{status:403});
      const result = await env.APP.scheduled({
        cron: searchParams.get("cron") ?? "",
        scheduledTime: new Date(Number(searchParams.get("time") ?? Date.now()))
      });
      return Response.json(result,{status:result.outcome === "ok" ? 200 : 500});
    }
    return env.APP.fetch(req);
  }
};
