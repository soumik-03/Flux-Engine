// Minimal Node.js 20+ client for FluxEngine REST API (zero dependencies).
import fs from "node:fs";

const BASE_URL = process.env.FLUX_URL ?? "http://localhost:8080";

async function submitAndWait(csvPath, preset = "ecommerce_catalog") {
  const form = new FormData();
  form.append("preset", preset);
  form.append("file", new Blob([fs.readFileSync(csvPath)], { type: "text/csv" }), "data.csv");

  const res = await fetch(`${BASE_URL}/v1/jobs`, { method: "POST", body: form });
  let job = await res.json();
  while (job.status !== "completed" && job.status !== "failed") {
    await new Promise((r) => setTimeout(r, 100));
    job = await (await fetch(`${BASE_URL}/v1/jobs/${job.id}`)).json();
  }
  return job;
}

const file = process.argv[2];
if (!file) {
  console.error("Usage: node examples/flux_client.mjs <path.csv> [preset]");
  process.exit(1);
}
console.log(JSON.stringify(await submitAndWait(file, process.argv[3]), null, 2));
