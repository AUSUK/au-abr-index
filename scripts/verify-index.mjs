#!/usr/bin/env node
/**
 * Pre-publish integrity & real-entity verification gate for dist/.
 * Validates SHA-256 checksums, monotonic block bounds, record counts,
 * and real binary-search + byte-range lookups on landmark Australian ABNs.
 */

import { createHash } from "node:crypto";
import { createReadStream, existsSync, openSync, readFileSync, readSync, closeSync } from "node:fs";
import { gunzipSync } from "node:zlib";
import path from "node:path";

const DIST_DIR = path.join(process.cwd(), "dist");

async function sha256File(filePath) {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(filePath)) {
    hash.update(chunk);
  }
  return hash.digest("hex");
}

function parseIdx(idxGzPath) {
  const text = gunzipSync(readFileSync(idxGzPath)).toString("utf8");
  const blocks = [];
  for (const line of text.split("\n")) {
    if (!line) continue;
    const [firstKey, lastKey, offsetStr, lengthStr] = line.split("\t");
    blocks.push({
      firstKey,
      lastKey,
      offset: Number.parseInt(offsetStr, 10),
      length: Number.parseInt(lengthStr, 10),
    });
  }
  return blocks;
}

function readBlockLines(datPath, block) {
  const fd = openSync(datPath, "r");
  try {
    const buf = Buffer.alloc(block.length);
    const bytesRead = readSync(fd, buf, 0, block.length, block.offset);
    if (bytesRead !== block.length) {
      throw new Error(`Short read: expected ${block.length}, got ${bytesRead}`);
    }
    return gunzipSync(buf).toString("utf8").split("\n").filter(Boolean);
  } finally {
    closeSync(fd);
  }
}

function lookupAbn(abn, blocks, datPath) {
  let lo = 0;
  let hi = blocks.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const b = blocks[mid];
    if (abn < b.firstKey) hi = mid - 1;
    else if (abn > b.lastKey) lo = mid + 1;
    else {
      const lines = readBlockLines(datPath, b);
      for (const line of lines) {
        if (line.startsWith(abn + "\t")) {
          const parts = line.split("\t");
          return {
            abn: parts[0],
            status: parts[1],
            statusFrom: parts[2],
            gst: parts[3] === "1",
            gstFrom: parts[4],
            entityTypeCode: parts[5],
            entityName: parts[6],
            state: parts[7],
            postcode: parts[8],
            acn: parts[9],
            dgr: parts[10] === "1",
            businessNames: parts[11] ? parts[11].split("|") : [],
          };
        }
      }
      return null;
    }
  }
  return null;
}

function searchName(prefix, blocks, datPath) {
  const q = prefix.toLowerCase().replace(/[^a-z0-9\s]/g, " ").replace(/\s+/g, " ").trim();
  let lo = 0;
  let hi = blocks.length - 1;
  let startIdx = blocks.length;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (blocks[mid].lastKey >= q) {
      startIdx = mid;
      hi = mid - 1;
    } else {
      lo = mid + 1;
    }
  }
  const hits = [];
  for (let i = startIdx; i < Math.min(blocks.length, startIdx + 2); i += 1) {
    const lines = readBlockLines(datPath, blocks[i]);
    for (const line of lines) {
      const parts = line.split("\t");
      if (parts[0].startsWith(q)) {
        hits.push({ key: parts[0], name: parts[1], abn: parts[2], type: parts[3], state: parts[4], gst: parts[6] === "1" });
      }
    }
  }
  return hits;
}

function assert(cond, msg) {
  if (!cond) {
    console.error(`FAIL: ${msg}`);
    process.exit(1);
  }
  console.log(`PASS: ${msg}`);
}

async function main() {
  if (existsSync(path.join(DIST_DIR, "SKIP_RELEASE"))) {
    console.log("Build skipped (data unchanged). Verification not needed.");
    return;
  }

  const manifestPath = path.join(DIST_DIR, "manifest.json");
  assert(existsSync(manifestPath), "manifest.json exists");
  const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));

  assert(manifest.totalAbnRecords > 15_000_000, `totalAbnRecords=${manifest.totalAbnRecords.toLocaleString()} (>15M)`);
  assert(manifest.activeAbnRecords > 8_000_000, `activeAbnRecords=${manifest.activeAbnRecords.toLocaleString()} (>8M)`);
  assert(manifest.gstRegisteredRecords > 2_000_000, `gstRegisteredRecords=${manifest.gstRegisteredRecords.toLocaleString()} (>2M)`);
  assert(manifest.nameIndexEntries > 8_000_000, `nameIndexEntries=${manifest.nameIndexEntries.toLocaleString()} (>8M)`);
  assert(Object.keys(manifest.entityTypes || {}).length >= 20, `entityTypes dictionary has ${Object.keys(manifest.entityTypes || {}).length} entries`);

  for (const [label, meta] of Object.entries(manifest.files)) {
    const p = path.join(DIST_DIR, meta.name);
    const actualHash = await sha256File(p);
    assert(actualHash === meta.sha256, `SHA-256 verified for ${label} (${meta.name})`);
  }

  const abnBlocks = parseIdx(path.join(DIST_DIR, manifest.files.abnIndex.name));
  const abnDat = path.join(DIST_DIR, manifest.files.abnData.name);
  for (let i = 1; i < abnBlocks.length; i += 1) {
    if (abnBlocks[i].firstKey < abnBlocks[i - 1].lastKey) {
      throw new Error(`ABN blocks out of order at block ${i}`);
    }
  }
  assert(abnBlocks.length > 5000, `ABN index has ${abnBlocks.length} strictly monotonic blocks`);

  // Landmark lookups
  const ato = lookupAbn("51824753556", abnBlocks, abnDat);
  assert(ato && ato.status === "A" && ato.gst === true, `ATO (51824753556): ${ato?.entityName}, Active, GST=${ato?.gst}`);

  const qbe = lookupAbn("11000000948", abnBlocks, abnDat);
  assert(qbe && qbe.status === "A" && qbe.gst === true, `QBE (11000000948): ${qbe?.entityName}, Active, GST=${qbe?.gst}`);

  const cancelled = lookupAbn("11000002568", abnBlocks, abnDat);
  assert(cancelled && cancelled.status === "C" && cancelled.gst === false, `Cancelled ABN (11000002568): ${cancelled?.entityName}, Status=${cancelled?.status}, GST=${cancelled?.gst}`);

  const activeNoGst = lookupAbn("11000003378", abnBlocks, abnDat);
  assert(activeNoGst && activeNoGst.status === "A" && activeNoGst.gst === false, `Active Non-GST ABN (11000003378): ${activeNoGst?.entityName}, Status=${activeNoGst?.status}, GST=${activeNoGst?.gst}`);

  const woventri = lookupAbn("14892425229", abnBlocks, abnDat);
  console.log("INFO: Woventri ABN lookup:", JSON.stringify(woventri));

  const nameBlocks = parseIdx(path.join(DIST_DIR, manifest.files.nameIndex.name));
  const nameDat = path.join(DIST_DIR, manifest.files.nameData.name);
  assert(nameBlocks.length > 3000, `Name index has ${nameBlocks.length} blocks`);

  const atoNames = searchName("australian taxation office", nameBlocks, nameDat);
  assert(atoNames.some((h) => h.abn === "51824753556"), `Name search "australian taxation office" found ${atoNames.length} hits including ATO`);

  const qbeNames = searchName("qbe insurance", nameBlocks, nameDat);
  assert(qbeNames.length > 0, `Name search "qbe insurance" found ${qbeNames.length} hits`);

  console.log("ALL INTEGRITY CHECKS PASSED!");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
