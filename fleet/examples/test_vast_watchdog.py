"""The watchdog against a stand-in `vastai`: which boxes it rents, and which
seller key each gets. Run: pip install vastai && python3 -m unittest fleet/examples/test_vast_watchdog.py"""
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest

from vastai.utils import parse_env  # the real CLI's reading of --env

HERE = pathlib.Path(__file__).parent
KEYS = [str(n) * 64 for n in range(1, 5)]
FAKE = """#!{python}
import json, os, sys
state = os.environ["STATE"]
s = json.load(open(state))
a = sys.argv[1:]
if a[:2] == ["show", "instances"]:
    print(json.dumps(s["boxes"]))
elif a[:2] == ["search", "offers"]:
    print(json.dumps([{{"id": n, "dph_total": 0.04, "total_flops": 12, "compute_cap": 610}} for n in range(100, 100 + int(os.environ.get("OFFERS", "10")))]))
elif a[:2] == ["create", "instance"]:
    s["next"] += 1
    s["boxes"].append({{"id": s["next"], "label": a[a.index("--label") + 1], "actual_status": "running", "env": a[a.index("--env") + 1]}})
    print(json.dumps({{"new_contract": s["next"], "instance_api_key": "never shown"}}))
elif a[:2] == ["destroy", "instance"]:
    s["boxes"] = [b for b in s["boxes"] if str(b["id"]) != a[2]]
    print("destroying instance " + a[2])
elif a[:2] == ["update", "instance"]:
    if os.environ.get("REFUSE"):
        print("Failed to update instance " + a[2] + ": no")
    else:
        next(b for b in s["boxes"] if str(b["id"]) == a[2])["new"] = a[a.index("--env") + 1]
        print("Instance " + a[2] + " updated successfully.\\n" + a[a.index("--env") + 1])
elif a[:2] == ["recycle", "instance"]:
    b = next(b for b in s["boxes"] if str(b["id"]) == a[2])
    b["env"] = b["new"]
    print("Recycling instance " + a[2] + ".")
json.dump(s, open(state, "w"))
"""


class Watchdog(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.state = pathlib.Path(self.dir.name, "state.json")
        self.cli = pathlib.Path(self.dir.name, "vastai")
        self.cli.write_text(FAKE.format(python=sys.executable))
        self.cli.chmod(0o755)

    def boxes(self, *boxes):
        self.state.write_text(json.dumps({"next": 1000, "boxes": [
            {"id": i, "label": label, "actual_status": status} for i, label, status in boxes]}))

    def run_it(self, code=0, **env):
        r = subprocess.run([sys.executable, HERE / "vast-watchdog.py"], capture_output=True, text=True, env={
            **os.environ, "VASTAI_BIN": str(self.cli), "STATE": str(self.state), "FLEET_RECIPIENTS": "Nexus=bafy",
            "FLEET_DESIRED": "4", "GITHUB_ACTIONS": "", **env})
        self.assertEqual(r.returncode, code, r.stdout + r.stderr)
        return r.stdout, {b["id"]: b for b in json.loads(self.state.read_text())["boxes"]}

    SELL = {"FLEET_SELL": "--max-chains 4", "FLEET_SELLER_KEYS": "\n".join(KEYS)}

    def test_sells_nothing_unless_told(self):
        self.boxes()
        _, boxes = self.run_it()
        self.assertEqual([b["label"] for b in boxes.values()], ["nexus-miner"] * 4)
        for b in boxes.values():
            self.assertEqual(parse_env(b["env"]), {"RECIPIENTS": "Nexus=bafy", "HOSTED_CHAINS": ""})

    def test_boxes_without_a_seller_are_left_until_replaced(self):
        self.boxes(*[(i, "nexus-miner", "running") for i in range(1, 5)])
        self.assertEqual(sorted(self.run_it(**self.SELL)[1]), [1, 2, 3, 4])
        out, boxes = self.run_it(FLEET_REPLACE="2", **self.SELL)
        self.assertEqual(sorted(boxes), [1, 3, 4, 1001])
        self.assertEqual(boxes[1001]["label"], "nexus-miner-s1")
        self.assertEqual(parse_env(boxes[1001]["env"]), {
            "RECIPIENTS": "Nexus=bafy", "HOSTED_CHAINS": "", "SELL": "--max-chains 4", "SELLER_KEY": KEYS[0]})
        for secret in [*KEYS, "never shown"]:
            self.assertNotIn(secret, out)

    def test_a_running_box_is_replaced_only_when_another_can_be_rented(self):
        self.boxes(*[(i, "nexus-miner", "running") for i in range(1, 3)])
        out, boxes = self.run_it(FLEET_REPLACE="1 2", FLEET_DESIRED="2", OFFERS="0")
        self.assertEqual(sorted(boxes), [1, 2])
        self.assertIn("no offer to rent in its place", out)
        _, boxes = self.run_it(FLEET_REPLACE="1 2", FLEET_DESIRED="2", OFFERS="1")
        self.assertEqual(sorted(boxes), [2, 1001])

    def test_a_box_is_updated_where_it_is(self):
        self.boxes(*[(i, f"nexus-miner-s{i}", "running") for i in range(1, 5)])
        new = {"FLEET_RECIPIENTS": "Nexus=bafy,Nexus/kindling=bafy", "FLEET_HOSTED_CHAINS": "Nexus/kindling", "FLEET_UPDATE": "3", "OFFERS": "0", **self.SELL}
        out, boxes = self.run_it(FLEET_DRY_RUN="1", **new)
        self.assertNotIn("env", boxes[3])
        out, boxes = self.run_it(**new)
        self.assertEqual(sorted(boxes), [1, 2, 3, 4])
        self.assertEqual(json.loads(boxes[3]["env"]), {"RECIPIENTS": "Nexus=bafy,Nexus/kindling=bafy", "HOSTED_CHAINS": "Nexus/kindling", "SELL": "--max-chains 4", "SELLER_KEY": KEYS[2]})
        self.assertNotIn("env", boxes[1])
        self.assertNotIn(KEYS[2], out)
        self.run_it(code=1, REFUSE="1", **new)
        self.run_it(code=1, **{**new, "FLEET_UPDATE": "77"})
        self.run_it(code=1, FLEET_REPLACE="3", **new)

    def test_a_dead_seller_s_key_goes_to_the_box_rented_in_its_place(self):
        self.boxes(*[(i, f"nexus-miner-s{i}", "exited" if i == 3 else "running") for i in range(1, 5)], (9, "someone-else", "exited"))
        _, boxes = self.run_it(**self.SELL)
        self.assertEqual(sorted(boxes), [1, 2, 4, 9, 1001])
        self.assertEqual(boxes[1001]["label"], "nexus-miner-s3")
        self.assertEqual(parse_env(boxes[1001]["env"])["SELLER_KEY"], KEYS[2])

    def test_too_few_keys_changes_nothing(self):
        self.boxes((1, "nexus-miner-s1", "exited"))
        for keys in ["", "\n".join(KEYS[:3]), " ".join([KEYS[0]] * 4), " ".join(KEYS[:3] + ["xyz"])]:
            _, boxes = self.run_it(code=1, FLEET_SELL="--max-chains 4", FLEET_SELLER_KEYS=keys)
            self.assertEqual(sorted(boxes), [1])

    def test_a_replacement_takes_the_address_of_the_box_it_replaces(self):
        tunnels = [f"https://host{n}.example.org token{n}" for n in range(1, 5)]
        self.boxes(*[(i, f"nexus-miner-s{i}", "exited" if i == 3 else "running") for i in range(1, 5)])
        out, boxes = self.run_it(**self.SELL, FLEET_TUNNELS="\n".join(tunnels), GITHUB_ACTIONS="true")
        env = parse_env(boxes[1001]["env"])
        self.assertEqual((env["PUBLIC_URL"], env["TUNNEL_TOKEN"], env["SELLER_KEY"]), ("https://host3.example.org", "token3", KEYS[2]))
        self.assertIn("::add-mask::token3", out)

    def test_an_address_for_each_seller_or_none(self):
        self.boxes((1, "nexus-miner-s1", "exited"))
        for tunnels in [["https://a.example t1"] * 4, [f"https://h{n}.example t{n}" for n in range(3)], [f"http://h{n}.example t{n}" for n in range(4)], [f"https://h{n}.example" for n in range(4)]]:
            _, boxes = self.run_it(code=1, **self.SELL, FLEET_TUNNELS="\n".join(tunnels))
            self.assertEqual(sorted(boxes), [1])


if __name__ == "__main__":
    unittest.main()
