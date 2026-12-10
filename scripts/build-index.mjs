#!/usr/bin/env node
/**
 * Streaming builder for the Australian Business Register (ABR) Bulk Extract
 * range-indexed lookup files.
 *
 * Data source: https://data.gov.au/data/dataset/abn-bulk-extract
 * License: Creative Commons Attribution 3.0 Australia (CC BY 3.0 AU)
 */

import { createHash } from "node:crypto";
import { createReadStream, createWriteStream, existsSync, mkdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { pipeline } from "node:stream/promises";
import { spawn, spawnSync } from "node:child_process";
import { createInterface } from "node:readline";
import { gzipSync } from "node:zlib";
import path from "node:path";

const CKAN_PACKAGE_URL =
  "https://data.gov.au/data/api/3/action/package_show?id=5bd7fcab-e315-42cb-8daf-50b7efc2027e";
const ABN_BLOCK_SIZE = 2000;
const NAME_BLOCK_SIZE = 2500;
const MAX_BUSINESS_NAMES_PER_ABN = 8;
const MAX_INDEXED_TRADING_NAMES = 4;

const ROOT_DIR = process.cwd();
const TMP_DIR = path.join(ROOT_DIR, "tmp");
const DIST_DIR = path.join(ROOT_DIR, "dist");

const XML_ENTITY_MAP = {
  "&amp;": "&",
  "&lt;": "<",
  "&gt;": ">",
  "&quot;": '"',
  "&apos;": "'",
};

function decodeXml(str) {
  if (!str || !str.includes("&")) return str;
  return str.replace(/&(amp|lt|gt|quot|apos);|&#(\d+);|&#x([0-9a-fA-F]+);/g, (m, named, dec, hex) => {
    if (named) return XML_ENTITY_MAP[m] ?? m;
    const code = dec ? Number.parseInt(dec, 10) : Number.parseInt(hex, 16);
    if (!Number.isFinite(code) || code <= 0 || code > 0x10ffff) return "";
    return String.fromCodePoint(code);
  });
}

function cleanField(str) {
  if (!str) return "";
  return decodeXml(str)
    .replace(/[\t\r\n]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function formatYyyymmdd(raw) {
  if (!raw || raw.length !== 8 || raw === "19000101" || !/^\d{8}$/.test(raw)) return "";
  return `${raw.slice(0, 4)}-${raw.slice(4, 6)}-${raw.slice(6, 8)}`;
}

function normalizeSearchKey(name) {
  return name
    .toLowerCase()
    .replace(/&/g, " and ")
    .replace(/[^a-z0-9\s]/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function extractTagContent(xml, openTag, closeTag) {
  const start = xml.indexOf(openTag);
  if (start === -1) return "";
  const contentStart = start + openTag.length;
  const end = xml.indexOf(closeTag, contentStart);
  if (end === -1) return "";
  return xml.slice(contentStart, end);
}

function extractTagValueWithAttrs(xml, tagName) {
  const openToken = `<${tagName}`;
  const start = xml.indexOf(openToken);
  if (start === -1) return null;
  const gt = xml.indexOf(">", start + openToken.length);
  if (gt === -1) return null;
  const attrs = xml.slice(start + openToken.length, gt);
  if (xml[gt - 1] === "/") {
    return { attrs, value: "" };
  }
  const closeToken = `</${tagName}>`;
  const end = xml.indexOf(closeToken, gt + 1);
  if (end === -1) return null;
  return { attrs, value: xml.slice(gt + 1, end) };
}

function getAttr(attrs, name) {
  const needle = `${name}="`;
  const start = attrs.indexOf(needle);
  if (start === -1) return "";
  const valStart = start + needle.length;
  const end = attrs.indexOf('"', valStart);
  if (end === -1) return "";
  return attrs.slice(valStart, end);
}

function parseAbrRecord(line, entityTypeMap) {
  if (line.includes('replaced="Y"')) return null;

  const abnTag = extractTagValueWithAttrs(line, "ABN");
  if (!abnTag) return null;
  const abn = abnTag.value.trim();
  if (abn.length !== 11 || !/^\d{11}$/.test(abn)) return null;

  const rawAbnStatus = getAttr(abnTag.attrs, "status");
  const status = rawAbnStatus === "ACT" ? "A" : "C";
  const statusFrom = formatYyyymmdd(getAttr(abnTag.attrs, "ABNStatusFromDate"));

  const entityTypeCode = cleanField(extractTagContent(line, "<EntityTypeInd>", "</EntityTypeInd>"));
  const entityTypeText = cleanField(extractTagContent(line, "<EntityTypeText>", "</EntityTypeText>"));
  if (entityTypeCode && entityTypeText && !entityTypeMap.has(entityTypeCode)) {
    entityTypeMap.set(entityTypeCode, entityTypeText);
  }

  let entityName = "";
  let individualAltName = "";
  const mainEntity = extractTagContent(line, "<MainEntity>", "</MainEntity>");
  if (mainEntity) {
    entityName = cleanField(extractTagContent(mainEntity, "<NonIndividualNameText>", "</NonIndividualNameText>"));
  } else {
    const legalEntity = extractTagContent(line, "<LegalEntity>", "</LegalEntity>");
    if (legalEntity) {
      const familyName = cleanField(extractTagContent(legalEntity, "<FamilyName>", "</FamilyName>"));
      const givenNames = [];
      let pos = 0;
      while (true) {
        const gStart = legalEntity.indexOf("<GivenName>", pos);
        if (gStart === -1) break;
        const gEnd = legalEntity.indexOf("</GivenName>", gStart + 11);
        if (gEnd === -1) break;
        const g = cleanField(legalEntity.slice(gStart + 11, gEnd));
        if (g) givenNames.push(g);
        pos = gEnd + 12;
      }
      if (familyName && givenNames.length > 0) {
        entityName = `${familyName}, ${givenNames.join(" ")}`;
        individualAltName = `${givenNames.join(" ")} ${familyName}`;
      } else {
        entityName = familyName || givenNames.join(" ");
      }
    }
  }

  const state = cleanField(extractTagContent(line, "<State>", "</State>"));
  const postcode = cleanField(extractTagContent(line, "<Postcode>", "</Postcode>"));

  const asicTag = extractTagValueWithAttrs(line, "ASICNumber");
  const acnRaw = asicTag ? asicTag.value.replace(/\D/g, "") : "";
  const acn = acnRaw.length === 9 ? acnRaw : "";

  const gstTag = extractTagValueWithAttrs(line, "GST");
  const gstActive = gstTag ? getAttr(gstTag.attrs, "status") === "ACT" : false;
  const gst = gstActive ? "1" : "0";
  const gstFrom = gstActive && gstTag ? formatYyyymmdd(getAttr(gstTag.attrs, "GSTStatusFromDate")) : "";

  let dgr = "";
  const dgrStart = line.indexOf("<DGR");
  if (dgrStart !== -1) {
    const dgrEnd = line.indexOf(">", dgrStart + 4);
    if (dgrEnd !== -1) {
      const dgrAttrs = line.slice(dgrStart + 4, dgrEnd);
      const dgrStatus = getAttr(dgrAttrs, "status");
      if (dgrStatus !== "CAN") {
        dgr = "1";
      }
    }
  }

  const businessNames = [];
  const seenNames = new Set();
  let otherPos = 0;
  while (businessNames.length < MAX_BUSINESS_NAMES_PER_ABN) {
    const oStart = line.indexOf("<OtherEntity>", otherPos);
    if (oStart === -1) break;
    const oEnd = line.indexOf("</OtherEntity>", oStart + 13);
    if (oEnd === -1) break;
    const block = line.slice(oStart + 13, oEnd);
    const bName = cleanField(extractTagContent(block, "<NonIndividualNameText>", "</NonIndividualNameText>")).replace(/\|/g, "/");
    if (bName) {
      const key = bName.toUpperCase();
      if (!seenNames.has(key) && key !== entityName.toUpperCase()) {
        seenNames.add(key);
        businessNames.push(bName);
      }
    }
    otherPos = oEnd + 14;
  }

  return {
    abn,
    status,
    statusFrom,
    gst,
    gstFrom,
    entityTypeCode,
    entityName,
    individualAltName,
    state,
    postcode,
    acn,
    dgr,
    businessNames,
  };
}

async function fetchCkanMetadata() {
  const res = await fetch(CKAN_PACKAGE_URL, {
    headers: { "User-Agent": "au-abr-index-builder/1.0 (+https://github.com/AUSUK/au-abr-index)" },
  });
  if (!res.ok) {
    throw new Error(`CKAN package_show failed: HTTP ${res.status}`);
  }
  const json = await res.json();
  if (!json?.success || !json?.result?.resources) {
    throw new Error("Unexpected CKAN API response structure.");
  }
  const resources = json.result.resources;
  const zipResources = resources.filter(
    (r) => String(r.format || "").toUpperCase() === "ZIP" && String(r.url || "").toLowerCase().endsWith(".zip"),
  );
  if (zipResources.length === 0) {
    throw new Error("No ZIP bulk extract resources found on data.gov.au.");
  }
  return {
    metadataModified: String(json.result.metadata_modified || ""),
    zipResources,
  };
}

async function downloadFile(url, destPath) {
  console.log(`Downloading ${url} ...`);
  const res = await fetch(url, {
    headers: { "User-Agent": "au-abr-index-builder/1.0 (+https://github.com/AUSUK/au-abr-index)" },
  });
  if (!res.ok || !res.body) {
    throw new Error(`Download failed (${res.status}) for ${url}`);
  }
  await pipeline(res.body, createWriteStream(destPath));
  const bytes = statSync(destPath).size;
  console.log(`Downloaded ${path.basename(destPath)} (${(bytes / (1024 * 1024)).toFixed(1)} MB)`);
}

async function processZipArchive(zipPath, abnOut, nameOut, state) {
  console.log(`Streaming XML entries from ${path.basename(zipPath)} ...`);
  const child = spawn("unzip", ["-p", zipPath], { stdio: ["ignore", "pipe", "pipe"] });
  const closePromise = new Promise((resolve, reject) => {
    child.once("error", reject);
    child.once("close", resolve);
  });
  let stderr = "";
  child.stderr.on("data", (chunk) => {
    stderr += chunk.toString("utf8");
  });

  const rl = createInterface({ input: child.stdout, crlfDelay: Infinity });
  let pending = "";

  for await (const rawLine of rl) {
    if (rawLine.includes("<ExtractTime>")) {
      const ts = extractTagContent(rawLine, "<ExtractTime>", "</ExtractTime>").trim();
      if (ts && (!state.extractTimestamp || ts > state.extractTimestamp)) {
        state.extractTimestamp = ts;
      }
    }

    let line = rawLine;
    if (pending) {
      pending += line;
      if (!pending.includes("</ABR>")) continue;
      line = pending;
      pending = "";
    } else if (!line.includes("<ABR ")) {
      continue;
    } else if (!line.includes("</ABR>")) {
      pending = line;
      continue;
    }

    const rec = parseAbrRecord(line, state.entityTypeMap);
    if (!rec) continue;

    state.totalAbnRecords += 1;
    if (rec.status === "A") state.activeAbnRecords += 1;
    if (rec.status === "A" && rec.gst === "1") state.gstRegisteredRecords += 1;

    const abnLine = `${rec.abn}\t${rec.status}\t${rec.statusFrom}\t${rec.gst}\t${rec.gstFrom}\t${rec.entityTypeCode}\t${rec.entityName}\t${rec.state}\t${rec.postcode}\t${rec.acn}\t${rec.dgr}\t${rec.businessNames.join("|")}\n`;
    if (!abnOut.write(abnLine)) {
      await new Promise((resolve) => abnOut.once("drain", resolve));
    }

    if (rec.status === "A") {
      const emittedKeys = new Set();
      const emitName = async (rawKeySource, displayName, typeCode) => {
        const key = normalizeSearchKey(rawKeySource);
        if (key.length < 2 || emittedKeys.has(`${key}|${typeCode}`)) return;
        emittedKeys.add(`${key}|${typeCode}`);
        state.nameIndexEntries += 1;
        const nameLine = `${key}\t${displayName}\t${rec.abn}\t${typeCode}\t${rec.state}\t${rec.postcode}\t${rec.gst}\n`;
        if (!nameOut.write(nameLine)) {
          await new Promise((resolve) => nameOut.once("drain", resolve));
        }
        if (key.startsWith("the ") && key.length >= 6) {
          const stripped = key.slice(4).trim();
          if (stripped.length >= 2 && !emittedKeys.has(`${stripped}|${typeCode}`)) {
            emittedKeys.add(`${stripped}|${typeCode}`);
            state.nameIndexEntries += 1;
            const aliasLine = `${stripped}\t${displayName}\t${rec.abn}\t${typeCode}\t${rec.state}\t${rec.postcode}\t${rec.gst}\n`;
            if (!nameOut.write(aliasLine)) {
              await new Promise((resolve) => nameOut.once("drain", resolve));
            }
          }
        }
      };

      if (rec.entityName) {
        await emitName(rec.entityName, rec.entityName, "E");
      }
      if (rec.individualAltName) {
        await emitName(rec.individualAltName, rec.entityName, "E");
      }
      for (const bn of rec.businessNames.slice(0, MAX_INDEXED_TRADING_NAMES)) {
        await emitName(bn, bn, "B");
      }
    }

    if (state.totalAbnRecords % 2_000_000 === 0) {
      console.log(`Parsed ${(state.totalAbnRecords / 1_000_000).toFixed(1)}M ABR records...`);
    }
  }

  const exitCode = await closePromise;
  if (exitCode !== 0) {
    throw new Error(`unzip -p failed (code ${exitCode}): ${stderr}`);
  }
}

function runExternalSort(inputPath, outputPath) {
  console.log(`Sorting ${path.basename(inputPath)} -> ${path.basename(outputPath)} ...`);
  const res = spawnSync(
    "sort",
    ["-S", "4G", "--parallel=4", "-T", TMP_DIR, "-u", inputPath, "-o", outputPath],
    {
      env: { ...process.env, LC_ALL: "C" },
      stdio: "inherit",
    },
  );
  if (res.status !== 0) {
    throw new Error(`GNU sort failed with status ${res.status}`);
  }
}

async function packSortedTsvToBlocks(sortedTsvPath, datPath, idxGzPath, blockSize, dedupeByKey = false) {
  console.log(`Packing ${path.basename(sortedTsvPath)} into ${blockSize}-row gzipped blocks...`);
  const datOut = createWriteStream(datPath);
  const idxLines = [];
  let offset = 0;
  let blockLines = [];
  let firstKey = "";
  let lastKey = "";
  let prevKey = "";
  let totalRows = 0;
  let blockCount = 0;

  const flushBlock = async () => {
    if (blockLines.length === 0) return;
    const raw = Buffer.from(blockLines.join("\n") + "\n", "utf8");
    const gz = gzipSync(raw, { level: 6 });
    if (!datOut.write(gz)) {
      await new Promise((resolve) => datOut.once("drain", resolve));
    }
    idxLines.push(`${firstKey}\t${lastKey}\t${offset}\t${gz.length}`);
    offset += gz.length;
    blockCount += 1;
    blockLines = [];
    firstKey = "";
    lastKey = "";
  };

  const rl = createInterface({ input: createReadStream(sortedTsvPath, { encoding: "utf8" }), crlfDelay: Infinity });
  for await (const line of rl) {
    if (!line) continue;
    const tab = line.indexOf("\t");
    if (tab <= 0) continue;
    const key = line.slice(0, tab);
    if (dedupeByKey && key === prevKey) continue;
    prevKey = key;
    if (!firstKey) firstKey = key;
    lastKey = key;
    blockLines.push(line);
    totalRows += 1;
    if (blockLines.length >= blockSize) {
      await flushBlock();
    }
  }
  await flushBlock();
  await new Promise((resolve, reject) => {
    datOut.on("error", reject);
    datOut.end(resolve);
  });

  const idxGz = gzipSync(Buffer.from(idxLines.join("\n") + "\n", "utf8"), { level: 9 });
  writeFileSync(idxGzPath, idxGz);
  console.log(
    `Packed ${totalRows.toLocaleString()} rows into ${blockCount.toLocaleString()} blocks ` +
      `(dat=${(offset / (1024 * 1024)).toFixed(1)} MB, idx.gz=${(idxGz.length / 1024).toFixed(1)} KB)`,
  );
  return { totalRows, blockCount, datBytes: offset, idxGzBytes: idxGz.length };
}

async function sha256File(filePath) {
  const hash = createHash("sha256");
  for await (const chunk of createReadStream(filePath)) {
    hash.update(chunk);
  }
  return hash.digest("hex");
}

async function main() {
  const releaseRepo = process.env.ABR_RELEASE_REPO || "AUSUK/au-abr-index";
  const force = process.argv.includes("--force") || process.env.FORCE_REBUILD === "true";

  rmSync(TMP_DIR, { recursive: true, force: true });
  rmSync(DIST_DIR, { recursive: true, force: true });
  mkdirSync(TMP_DIR, { recursive: true });
  mkdirSync(DIST_DIR, { recursive: true });

  const ckan = await fetchCkanMetadata();
  console.log(`data.gov.au ABN Bulk Extract metadata_modified=${ckan.metadataModified}, zips=${ckan.zipResources.length}`);

  if (!force) {
    try {
      const currentRes = await fetch(`https://github.com/${releaseRepo}/releases/download/latest/manifest.json`);
      if (currentRes.ok) {
        const currentManifest = await currentRes.json();
        if (currentManifest?.metadataModified === ckan.metadataModified) {
          console.log(`Latest release already matches metadata_modified=${ckan.metadataModified}. Skipping rebuild.`);
          writeFileSync(path.join(DIST_DIR, "SKIP_RELEASE"), "unchanged\n");
          return;
        }
      }
    } catch {
      // First run or release not yet published
    }
  }

  const abnRawPath = path.join(TMP_DIR, "abn-raw.tsv");
  const nameRawPath = path.join(TMP_DIR, "name-raw.tsv");
  const abnOut = createWriteStream(abnRawPath);
  const nameOut = createWriteStream(nameRawPath);

  const state = {
    totalAbnRecords: 0,
    activeAbnRecords: 0,
    gstRegisteredRecords: 0,
    nameIndexEntries: 0,
    extractTimestamp: "",
    entityTypeMap: new Map(),
  };

  for (let i = 0; i < ckan.zipResources.length; i += 1) {
    const resource = ckan.zipResources[i];
    const zipPath = path.join(TMP_DIR, `bulk_part_${i + 1}.zip`);
    await downloadFile(resource.url, zipPath);
    await processZipArchive(zipPath, abnOut, nameOut, state);
    rmSync(zipPath, { force: true });
  }

  await new Promise((resolve, reject) => {
    abnOut.on("error", reject);
    abnOut.end(resolve);
  });
  await new Promise((resolve, reject) => {
    nameOut.on("error", reject);
    nameOut.end(resolve);
  });

  console.log(
    `Extraction complete: total=${state.totalAbnRecords.toLocaleString()}, ` +
      `active=${state.activeAbnRecords.toLocaleString()}, ` +
      `gstActive=${state.gstRegisteredRecords.toLocaleString()}, ` +
      `nameEntries=${state.nameIndexEntries.toLocaleString()}`,
  );

  // Sort and pack ABN index
  const abnSortedPath = path.join(TMP_DIR, "abn-sorted.tsv");
  runExternalSort(abnRawPath, abnSortedPath);
  rmSync(abnRawPath, { force: true });

  const abnDatPath = path.join(DIST_DIR, "abr-abn.v1.dat");
  const abnIdxPath = path.join(DIST_DIR, "abr-abn.v1.idx.gz");
  const abnStats = await packSortedTsvToBlocks(abnSortedPath, abnDatPath, abnIdxPath, ABN_BLOCK_SIZE, true);
  rmSync(abnSortedPath, { force: true });

  // Sort and pack Business Name index
  const nameSortedPath = path.join(TMP_DIR, "name-sorted.tsv");
  runExternalSort(nameRawPath, nameSortedPath);
  rmSync(nameRawPath, { force: true });

  const nameDatPath = path.join(DIST_DIR, "abr-name.v1.dat");
  const nameIdxPath = path.join(DIST_DIR, "abr-name.v1.idx.gz");
  const nameStats = await packSortedTsvToBlocks(nameSortedPath, nameDatPath, nameIdxPath, NAME_BLOCK_SIZE);
  rmSync(nameSortedPath, { force: true });

  const extractDate = (state.extractTimestamp || ckan.metadataModified || new Date().toISOString()).slice(0, 10);
  const releaseTag = `v${extractDate}`;
  const baseUrl = `https://github.com/${releaseRepo}/releases/download/${releaseTag}`;

  const entityTypes = Object.fromEntries([...state.entityTypeMap.entries()].sort(([a], [b]) => a.localeCompare(b)));

  const manifest = {
    version: 1,
    releaseTag,
    baseUrl,
    source: "Australian Business Register (ABR) ABN Bulk Extract via data.gov.au",
    license: "Creative Commons Attribution 3.0 Australia (CC BY 3.0 AU)",
    licenseUrl: "https://creativecommons.org/licenses/by/3.0/au/",
    datasetUrl: "https://data.gov.au/data/dataset/abn-bulk-extract",
    metadataModified: ckan.metadataModified,
    extractDate,
    extractTimestamp: state.extractTimestamp || ckan.metadataModified,
    builtAt: new Date().toISOString(),
    totalAbnRecords: abnStats.totalRows,
    activeAbnRecords: state.activeAbnRecords,
    gstRegisteredRecords: state.gstRegisteredRecords,
    nameIndexEntries: nameStats.totalRows,
    entityTypes,
    files: {
      abnIndex: {
        name: "abr-abn.v1.idx.gz",
        blocks: abnStats.blockCount,
        bytes: abnStats.idxGzBytes,
        sha256: await sha256File(abnIdxPath),
      },
      abnData: {
        name: "abr-abn.v1.dat",
        bytes: abnStats.datBytes,
        sha256: await sha256File(abnDatPath),
      },
      nameIndex: {
        name: "abr-name.v1.idx.gz",
        blocks: nameStats.blockCount,
        bytes: nameStats.idxGzBytes,
        sha256: await sha256File(nameIdxPath),
      },
      nameData: {
        name: "abr-name.v1.dat",
        bytes: nameStats.datBytes,
        sha256: await sha256File(nameDatPath),
      },
    },
  };

  writeFileSync(path.join(DIST_DIR, "manifest.json"), JSON.stringify(manifest, null, 2) + "\n", "utf8");
  rmSync(TMP_DIR, { recursive: true, force: true });
  console.log(`Built release ${releaseTag} cleanly in ${DIST_DIR}`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
