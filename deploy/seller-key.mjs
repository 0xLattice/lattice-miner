// Writes the seller's key (SELLER_KEY, 64 hex digits) where Hearth keeps it
// under HOME, and the sponsor's, derived from it: a box rented in place of
// another then goes on with the same offer, and the same coin.
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const [hearth, hex] = [process.argv[2], process.env.SELLER_KEY ?? ""];
if (!/^[0-9a-f]{64}$/.test(hex)) throw new Error("SELLER_KEY is a private key, 64 lowercase hex digits");
const sdk = await import(join(hearth, "vendor/lattice-sdk.js"));
const { keyFileJSON } = await import(join(hearth, "client/tx.mjs"));
const dir = join(process.env.HOME, ".hearth/node/hearth");
mkdirSync(dir, { recursive: true, mode: 0o700 });
const sponsor = createHash("sha256").update(`hearth sponsor\0${hex}`).digest("hex");
for (const [file, key] of [["seller.json", hex], ["sponsor.json", sponsor]]) {
  const path = join(dir, file), text = keyFileJSON(sdk, sdk.hexToBytes(key));
  if (!existsSync(path)) writeFileSync(path, text, { mode: 0o600, flag: "wx" });
  // Never over another key: it may hold coin, or owe its buyers.
  else if (JSON.parse(readFileSync(path, "utf8")).privateKey !== key) throw new Error(`${path} holds another key than SELLER_KEY gives`);
}
