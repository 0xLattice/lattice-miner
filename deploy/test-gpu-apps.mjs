// deploy/gpu-apps.mjs on two real nodes with no other peers: the seller's,
// which hosts a market and an app, and the miner's, which hosts only Nexus.
//
//   LATTICE=<lattice> MINER=<this repository's lattice-miner> node deploy/test-gpu-apps.mjs    (lattice-node beside lattice)
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const { LATTICE, MINER } = process.env, HERE = dirname(fileURLToPath(import.meta.url)), dir = mkdtempSync(join(tmpdir(), "gpu-apps-"));
const MARKET = "Nexus/hearth", APP = "Nexus/shop", children = [], t0 = Date.now();
const say = (line) => console.log(`[${((Date.now() - t0) / 1000).toFixed(0)}s] ok    ${line}`), sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(what, check, seconds = 120) {
  let last;
  for (const end = Date.now() + seconds * 1000; Date.now() < end; await sleep(500)) try { const v = await check(); if (v) return v; } catch (e) { last = e; }
  throw new Error(`timed out: ${what}${last ? ` (${last.message})` : ""}`);
}
const read = (file) => JSON.parse(readFileSync(file, "utf8")), write = (file, value) => writeFileSync(file, JSON.stringify(value));
const key = (name) => { const file = join(dir, name); execFileSync(LATTICE, ["key", "generate", "--out", file], { stdio: "ignore" }); return read(file).address; };
function node(name, ports, more = {}) {
  const root = join(dir, name), lattice = (...args) => execFileSync(LATTICE, [...args, "--root", root], { encoding: "utf8" });
  lattice("init");
  write(join(root, "lattice.json"), { ...read(join(root, "lattice.json")), ...ports, webSocket: 0, peers: [], ...more });
  const up = () => { const log = openSync(join(root, "node.log"), "a"); children.push(spawn(LATTICE, ["up", "--root", root], { stdio: ["ignore", log, log] })); };
  const get = async (route) => { const r = await fetch(`http://127.0.0.1:${ports.publicRead}${route}`); if (!r.ok) throw Object.assign(new Error(`${name} ${route}: HTTP ${r.status}`), { status: r.status }); return r.json(); };
  return { root, lattice, up, get, id: lattice("identity").match(/\b[0-9a-f]{64}\b/)[0], height: async (path) => Number((await get(`/api/chain/info?chainPath=${path}`)).height) };
}
const mine = (at, config) => { const file = join(at.root, "miner.json"); write(file, config); const log = openSync(join(at.root, "mining.log"), "a");
  const child = spawn(MINER, ["run", "--node", `http://127.0.0.1:${read(join(at.root, "lattice.json")).rpc}`, "--cookie-file", join(at.root, "chains/Nexus/.cookie"), "--config", file], { stdio: ["ignore", log, log] }); children.push(child); return child; };
const paid = async (at, path, n = 20) => { const top = await at.height(path), out = []; for (let h = top; h > Math.max(0, top - n); h--) out.push((await at.get(`/api/block/${h}?chainPath=${path}`)).rewardRecipient); return out; };

try {
  const operator = key("operator"), sponsor = key("sponsor");
  const gpu = node("gpu", { listen: 28141, rpc: 28142, publicRead: 28143 });
  const seller = node("seller", { listen: 28151, rpc: 28152, publicRead: 28153 }, { peers: [`${gpu.id}@127.0.0.1:28141`] });
  mkdirSync(join(seller.root, "hearth")); write(join(seller.root, "hearth/sponsor.json"), { address: sponsor });
  gpu.up(); seller.lattice("child", "create", MARKET); seller.lattice("child", "create", APP); seller.up();
  await until("both nodes", async () => (await gpu.height("Nexus")) >= 0 && (await seller.height("Nexus")) >= 0);
  // The seller's own miner makes both chains' first blocks.
  const cpu = mine(seller, { worker: "cpu", workers: 1, recipients: { Nexus: operator, [MARKET]: sponsor, [APP]: sponsor } });
  await until("the market and the app", async () => (await seller.height(MARKET)) > 5 && (await seller.height(APP)) > 5, 300);
  cpu.kill("SIGTERM"); await new Promise((ok) => cpu.on("exit", ok)); await sleep(3000);

  mine(gpu, { worker: "cpu", workers: 1, recipients: { Nexus: operator } });
  children.push(spawn(process.execPath, [join(HERE, "gpu-apps.mjs"), gpu.root, join(gpu.root, "miner.json"), seller.root], { stdio: "inherit" }));
  const fragment = join(seller.root, "config.d/hostmarket.json"); mkdirSync(dirname(fragment), { recursive: true });
  write(fragment, { hostedChains: [MARKET] });
  await sleep(8000);
  await assert.rejects(gpu.height(MARKET), { status: 404 }); await assert.rejects(gpu.height(APP), { status: 404 });
  say("with nothing leased, the GPU's node hosts Nexus only");

  const [market, app, nexus] = [await seller.height(MARKET), await seller.height(APP), await gpu.height("Nexus")];
  write(fragment, { hostedChains: [MARKET, APP] });
  await until("the GPU's node to host the app", async () => (await gpu.height(APP)) >= app);
  say("the app leased, the GPU's node takes it from the seller's");
  await until("the app's blocks to reach the seller's node", async () => (await seller.height(APP)) > app + 25, 300);
  say(`the GPU makes the app's blocks, and the seller's node has them (${app} to ${await seller.height(APP)})`);
  assert.deepEqual(new Set(await paid(seller, APP)), new Set([sponsor])); say("they pay the seller's sponsor");
  await until("Nexus to go on", async () => (await gpu.height("Nexus")) > nexus + 5, 300);
  assert.deepEqual(new Set(await paid(gpu, "Nexus", 5)), new Set([operator])); say("Nexus goes on, and pays the operator");
  await assert.rejects(gpu.height(MARKET), { status: 404 }); assert.equal(await seller.height(MARKET), market); say("the market gets no block from the GPU");

  write(fragment, { hostedChains: [MARKET] });
  await until("the app to be dropped", async () => gpu.height(APP).then(() => false, (e) => e.status === 404));
  assert.deepEqual(read(join(gpu.root, "miner.json")).recipients, { Nexus: operator }); say("the lease over, the GPU's node drops the app");
  console.log("== PASS");
} catch (e) { console.error("== FAILED", e); process.exitCode = 1; for (const n of ["gpu/node.log", "gpu/mining.log", "seller/node.log"]) try { console.error(`-- ${n}\n${readFileSync(join(dir, n), "utf8").split("\n").slice(-25).join("\n")}`); } catch {} }
finally { for (const c of children) c.kill("SIGTERM"); await sleep(3000); for (const c of children) c.kill("SIGKILL"); if (!process.exitCode) rmSync(dir, { recursive: true, force: true }); }
process.exit();
