// Has the GPU mine the apps this box sells hosting for, at its whole rate:
// one hash counts for Nexus and for every chain the miner's node carries, so
// Nexus gets what it did. Every few seconds it reads which chains the
// seller's node (deploy/seller.sh) is paid to host, and has the miner's node
// host them too, from the seller's node over loopback, their rewards to the
// seller's sponsor as its own miner pays them.
//
// Never the market: at a GPU's rate its difficulty would leave no block to
// the hosts who mine it with a processor, and each needs one to make its
// first offer.
//
//   node gpu-apps.mjs <miner's node root> <miner.json> <seller's node root> [<market>]
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const [root, minerFile, seller, market = "Nexus/hearth"] = process.argv.slice(2);
const EVERY = 5_000, FRAGMENT = "hearth-apps";
const read = (file) => JSON.parse(readFileSync(file, "utf8"));
const log = (line) => console.log(`gpu-apps: ${line}`);
const within = (path, top) => path === top || path.startsWith(`${top}/`);

/** The operator API of the node at `at`: its cookie is read each time, for a restart changes it. */
async function api(at, route, { method = "GET", body } = {}) {
  const cookie = readFileSync(join(at, "chains/Nexus/.cookie"), "utf8").trim();
  const response = await fetch(`http://127.0.0.1:${read(join(at, "lattice.json")).rpc ?? 8080}${route}`, { method, signal: AbortSignal.timeout(30_000),
    headers: { Authorization: `Basic ${Buffer.from(cookie).toString("base64")}`, ...(body ? { "Content-Type": "application/json" } : {}) }, body: body && JSON.stringify(body) });
  if (!response.ok && !(method === "DELETE" && response.status === 404)) throw new Error(`${method} ${route}: HTTP ${response.status} ${(await response.text()).slice(0, 200)}`);
  return response;
}

/** The chains the seller hosts for leases: its fragment less the market, and what neither may carry. */
function sold() {
  const file = join(seller, "config.d/hostmarket.json");
  const listed = existsSync(file) ? read(file).hostedChains ?? [] : [];
  // A chain above the market cannot be told from an app, and one below it would bring the market along.
  return listed.filter((path) => !within(path, market) && !within(market, path)).sort();
}

const own = read(minerFile).recipients ?? {};
/** Pays `apps` to the seller's sponsor in miner.json, which the miner reads before every template; a whole file or none. */
function pay(apps) {
  const now = read(minerFile), to = apps.length ? read(join(seller, "hearth/sponsor.json")).address : undefined;
  const recipients = { ...Object.fromEntries(apps.map((path) => [path, to])), ...own };
  if (JSON.stringify(recipients) === JSON.stringify(now.recipients)) return;
  writeFileSync(`${minerFile}.tmp`, JSON.stringify({ ...now, recipients }));
  renameSync(`${minerFile}.tmp`, minerFile);
}

let shown, said, identity;
async function pass() {
  const apps = sold();
  // Paid before it is mined, or its first blocks would burn their reward.
  pay(apps);
  let fragment;
  if (apps.length) {
    identity ??= execFileSync(process.env.LATTICE ?? "lattice", ["identity", "--root", seller], { encoding: "utf8" }).match(/\b[0-9a-f]{64}\b/)[0];
    const { listen = 4001 } = read(join(seller, "lattice.json"));
    fragment = { hostedChains: apps, peers: Object.fromEntries(apps.map((path) => [path, [`${identity}@127.0.0.1:${listen}`]])) };
  }
  if (JSON.stringify(fragment ?? null) !== shown) {
    await api(root, `/config/fragments/${FRAGMENT}`, fragment ? { method: "PUT", body: fragment } : { method: "DELETE" });
    shown = JSON.stringify(fragment ?? null);
    log(apps.length ? `the GPU mines ${apps.join(" ")}` : "no app to mine");
  }
  said = undefined;
}

for (;;) {
  try { await pass(); } catch (e) { if (e.message !== said) log(`${(said = e.message)} (trying again)`); }
  await new Promise((r) => setTimeout(r, EVERY));
}
