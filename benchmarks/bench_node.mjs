#!/usr/bin/env node
// Streaming zero-dependency Node.js baseline matching FluxEngine Week 1 rules.

import fs from "node:fs";
import readline from "node:readline";

const EXPECTED_HEADER = "id,name,email,company,amount,currency,created_at,notes_html";
const EMAIL_RE = /^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$/;
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const TAG_RE = /<[^>]*>/g;
const CURRENCIES = new Set(["USD", "EUR", "GBP", "INR", "JPY"]);

function parseArgs(argv) {
  const out = {};
  for (let i = 2; i < argv.length; i += 2) {
    out[argv[i]] = argv[i + 1];
  }
  return out;
}

function parseCsvLine(line) {
  const fields = [];
  let cur = "";
  let inQuotes = false;
  for (let i = 0; i < line.length; i++) {
    const ch = line[i];
    if (inQuotes) {
      if (ch === '"') {
        if (line[i + 1] === '"') {
          cur += '"';
          i++;
        } else {
          inQuotes = false;
        }
      } else {
        cur += ch;
      }
    } else if (ch === '"') {
      inQuotes = true;
    } else if (ch === ",") {
      fields.push(cur);
      cur = "";
    } else {
      cur += ch;
    }
  }
  fields.push(cur);
  return fields;
}

function isValidIsoDate(raw) {
  if (!DATE_RE.test(raw)) return false;
  const [y, m, d] = raw.split("-").map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d));
  return (
    dt.getUTCFullYear() === y &&
    dt.getUTCMonth() === m - 1 &&
    dt.getUTCDate() === d
  );
}

function escapeCsv(val) {
  const s = String(val);
  if (s.includes(",") || s.includes('"') || s.includes("\n")) {
    return '"' + s.replaceAll('"', '""') + '"';
  }
  return s;
}

async function main() {
  const args = parseArgs(process.argv);
  const t0 = performance.now();

  const seen = new Set();
  let total = 0;
  let clean = 0;
  let duplicates = 0;
  let invalid = 0;
  let rowNumber = 0;

  const cleanStream = fs.createWriteStream(args["--clean-out"], { highWaterMark: 256 * 1024 });
  const errStream = fs.createWriteStream(args["--errors-out"], { highWaterMark: 256 * 1024 });
  errStream.write("row_number,error_reason,raw_row\n");

  const rl = readline.createInterface({
    input: fs.createReadStream(args["--input"], { highWaterMark: 256 * 1024 }),
    crlfDelay: Infinity,
  });

  for await (const line of rl) {
    rowNumber++;
    if (rowNumber === 1) {
      if (line.trim() !== EXPECTED_HEADER) {
        throw new Error(`Invalid CSV header: ${line}`);
      }
      continue;
    }

    total++;
    const row = parseCsvLine(line);
    let reason = null;
    let rid = "";
    let name = "";
    let email = "";
    let company = "";
    let amount = 0;
    let cents = 0;
    let currency = "";
    let createdAt = "";
    let notesRaw = "";

    if (row.length !== 8) {
      reason = "wrong_column_count";
    } else {
      rid = row[0].trim();
      name = row[1].trim();
      email = row[2].trim().toLowerCase();
      company = row[3].trim();
      const amountRaw = row[4].trim();
      currency = row[5].trim().toUpperCase();
      createdAt = row[6].trim();
      notesRaw = row[7];

      if (!rid) reason = "missing_id";
      else if (!name) reason = "missing_name";
      else if (email.length < 5 || email.length > 254 || !EMAIL_RE.test(email)) reason = "invalid_email";
      else {
        const val = Number(amountRaw);
        if (amountRaw === "" || !Number.isFinite(val) || val < 0) reason = "invalid_amount";
        else {
          cents = Math.round(val * 100);
          amount = cents / 100;
        }
      }
      if (!reason && !CURRENCIES.has(currency)) reason = "invalid_currency";
      if (!reason && !isValidIsoDate(createdAt)) reason = "invalid_date";
    }

    if (reason) {
      invalid++;
      errStream.write(`${rowNumber},${reason},${escapeCsv(row.join(","))}\n`);
      continue;
    }

    const key = `${email}|${createdAt}|${cents}|${currency}`;
    if (seen.has(key)) {
      duplicates++;
      continue;
    }
    seen.add(key);

    const notes = notesRaw.replace(TAG_RE, "").trim();
    const ok = cleanStream.write(
      JSON.stringify({ id: rid, name, email, company, amount, currency, created_at: createdAt, notes }) + "\n"
    );
    if (!ok) {
      await new Promise((res) => cleanStream.once("drain", res));
    }
    clean++;
  }

  await Promise.all([
    new Promise((res, rej) => cleanStream.end((e) => (e ? rej(e) : res()))),
    new Promise((res, rej) => errStream.end((e) => (e ? rej(e) : res()))),
  ]);

  const wallMs = performance.now() - t0;
  const rowsPerSec = wallMs > 0 ? total / (wallMs / 1000) : 0;
  console.log(
    JSON.stringify({
      engine: "node-stream",
      total,
      clean,
      duplicates,
      invalid,
      wall_ms: wallMs,
      rows_per_sec: rowsPerSec,
    })
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
