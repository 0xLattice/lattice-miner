"""Runs mine.ps1 on a Windows machine, as a user would: in a console of its own, until it mines Nexus through the node it set up, then Ctrl-C; and
once more, on what the first run left.

    python test-mine.py <folder with the miner> [<folder with the node>]
    python test-mine.py     # the latest release, by the line the README gives

It joins the real network, searching on the processor.
"""
import json, os, pathlib, socket, subprocess, sys, tempfile, time

RELEASED = "irm https://github.com/0xLattice/lattice-miner/releases/latest/download/mine.ps1 | iex"
script = str(pathlib.Path(__file__).parent / "mine.ps1")
# With a folder, its programs first, then the ones the script downloads.
node = ["-NodeBin", sys.argv[2]] if len(sys.argv) > 2 else []
commands = ([["-File", script, "-Cpu", "-Bin", sys.argv[1], *node], ["-File", script, "-Cpu", *node]]
            if len(sys.argv) > 1 else [["-Command", RELEASED]] * 2)
# A user name puts its spaces and accents in every path the script uses.
home = pathlib.Path(tempfile.mkdtemp()) / "Ada Lóvelace"
home.mkdir()
sys.stdout.reconfigure(encoding="utf-8")
# Ctrl-C to every process in the console of the process it is given, as the key
# would send it. Run as a process of its own: joining a console changes the
# process that does.
CTRL_C = """
import ctypes, sys
kernel = ctypes.windll.kernel32
kernel.FreeConsole()
assert kernel.AttachConsole(int(sys.argv[1])), kernel.GetLastError()
kernel.SetConsoleCtrlHandler(None, True)
assert kernel.GenerateConsoleCtrlEvent(0, 0), kernel.GetLastError()
"""


def run(name, command):
    """What the script said, from its start to its end by Ctrl-C."""
    log = home / f"{name}.log"
    with log.open("wb") as out:
        shell = subprocess.Popen(
            ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", *command],
            stdout=out, stderr=subprocess.STDOUT, creationflags=subprocess.CREATE_NEW_CONSOLE,
            env={**os.environ, "LOCALAPPDATA": str(home), "LATTICE_MINER_BACKEND": "cpu"})
    shown = 0

    def text():
        nonlocal shown
        said = log.read_bytes().decode("utf-8", "replace")
        print(said[shown:], end="", flush=True)
        shown = len(said)
        return said

    deadline = time.time() + 900
    while "recipients: Nexus=" not in text():
        if shell.poll() is not None or time.time() > deadline:
            sys.exit(f"{name}: not mining (exit {shell.poll()})")
        time.sleep(1)
    time.sleep(20)  # a template fetched, the worker searching it

    subprocess.run([sys.executable, "-c", CTRL_C, str(shell.pid)], check=True)
    try:
        shell.wait(120)
    finally:
        said = text()
    assert "NOT MINING" not in said, "the node gave no template"
    assert "worker 0 failed" not in said, "the worker did not outlive Ctrl-C"
    assert "mining stopped" in said, "the miner did not stop in its own time"
    assert "Stopping the node" in said, "the node was left running"
    assert "BACK UP ITS KEY" in said, "the rewards' key was not found"
    return said


# Another program on the node's port, as the WSL node of the earlier version is.
with socket.create_server(("127.0.0.1", 8080)):
    refused = subprocess.run(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", *commands[0]],
                             capture_output=True, timeout=120, env={**os.environ, "LOCALAPPDATA": str(home)})
said = (refused.stdout + refused.stderr).decode("utf-8", "replace")
print(said, flush=True)
# Windows PowerShell breaks an error's lines anywhere.
assert refused.returncode and "127.0.0.1:8080isinuse" in "".join(said.split()), "the port's use was not explained"

first, second = run("first", commands[0]), run("second", commands[1])
assert "Made a key" in first and "Made a key" not in second
assert bool(node) != ("Downloading the Lattice node" in first) and "Downloading the Lattice node" not in second
folder = home / "lattice-miner"
key = json.loads((folder / "node/reward-key.json").read_text())
paid = json.loads((folder / "miner.json").read_text(encoding="utf-8"))["recipients"]["Nexus"]
assert paid == key["address"], (paid, key["address"])
assert all(f"recipients: Nexus={paid}" in said for said in (first, second))
print("\nmine.ps1 set up, mined and stopped, twice")
