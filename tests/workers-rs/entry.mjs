import { initSync, fetch as handler } from "./tinyflare_probe.js";
import module from "./tinyflare_probe_bg.wasm";
initSync({ module });
export default { fetch: handler };
