// A deterministic planner lets the harness exercise both branches offline.
function plan(latencyMs) {
  return latencyMs > 500 ? "inspect_deploy" : "monitor";
}

export default {
  async fetch(request, env) {
    if (request.method === "PUT") {
      await env.REPORTS.put("deploy.json", await request.text());
      return Response.json({ ready: true });
    }
    if (request.method === "POST") {
      const job = await request.json();
      await env.JOBS.send(job, { contentType: "json" });
      return Response.json({ accepted: job.run_id }, { status: 202 });
    }
    const id = new URL(request.url).searchParams.get("id");
    const report = await env.REPORTS.get("runs/" + id);
    return report ? Response.json(await report.json()) : new Response(null, { status: 404 });
  },

  async queue(batch, env) {
    for (const message of batch.messages) {
      const { run_id, latency_ms } = message.body;
      const tool = plan(latency_ms);
      const deploy = tool === "inspect_deploy" ? await env.REPORTS.get("deploy.json") : null;
      const decision = { run_id, tool, revision: deploy ? (await deploy.json()).revision : "none" };
      await env.REPORTS.put("runs/" + run_id, JSON.stringify(decision));
      await env.TRACE.send([decision]);
      message.ack();
    }
  }
};
