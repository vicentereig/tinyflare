// Optional Basin request capture only.
const id = () => crypto.randomUUID().replaceAll("-", "");
const object = value => value && typeof value==="object" && !Array.isArray(value);

export default {
  async fetch(req,env) {
    const path=new URL(req.url).pathname;
    if(path==="/basin/events" && env.CAPTURE && req.method==="POST") {
      if(req.headers.get("authorization")!=="Bearer tinyflare-local") return new Response(null,{status:401});
      if(req.headers.has("content-encoding")) return new Response(null,{status:501});
      if(req.headers.get("content-type")?.split(";")[0]!=="application/json") return new Response(null,{status:415});
      const raw=await req.arrayBuffer();
      if(raw.byteLength>5000000) return new Response(null,{status:413});
      let events;
      try {events=JSON.parse(new TextDecoder("utf-8",{fatal:true}).decode(raw));}
      catch {return new Response(null,{status:400});}
      if(!Array.isArray(events) || !events.length || !events.every(object)) return new Response(null,{status:400});
      const key="captures/"+id()+".json";
      await env.ARCHIVE.put(key,raw);
      return Response.json({captureOnly:true,key});
    }
    return new Response("Unsupported local API",{status:501});
  }
};
