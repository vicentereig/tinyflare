import { WorkerEntrypoint } from "cloudflare:workers";

// The service binding uses workerd RPC. Only accepted batches resolve send().
export default class Pipeline extends WorkerEntrypoint {
  async send(records) {
    if (!Array.isArray(records) || !records.length ||
        records.some(row => row === null || typeof row !== "object" || Array.isArray(row))) {
      throw new TypeError("Expected a non-empty array of event objects");
    }
    const result = await this.env.INGEST.fetch("http://ingest/send", {
      method: "POST",
      headers: {"content-type": "application/json"},
      body: JSON.stringify(records)
    });
    if (!result.ok) throw new Error("Pipeline rejected the batch: " + await result.text());
  }
}
