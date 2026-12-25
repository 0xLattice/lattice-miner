"""Runs mine.ps1 on a Windows machine with WSL, as a user would: in a console
of its own, until it mines Nexus through the node it set up, then Ctrl-C; and
once more, on what the first run left.

    python test-mine.py <folder with the two executables>
    python test-mine.py     # the latest release, by the line the README gives

It joins the real network, searching on the processor.
"""
import ctypes, os, pathlib, subprocess, sys, tempfile, time

RELEASED = "irm https://github.com/0xLattice/lattice-miner/releases/latest/download/mine.ps1 | iex"
script = str(pathlib.Path(__file__).parent / "mine.ps1")
command = (["-File", script, "-Cpu", "-Bin", sys.argv[1]] if len(sys.argv) > 1
           else ["-Command", RELEASED])
# A user name puts its spaces and accents in every path the script uses.
home = pathlib.Path(tempfile.mkdtemp()) / "Ada Lóvelace"
home.mkdir()
sys.stdout.reconfigure(encoding="utf-8")
kernel = ctypes.windll.kernel32
kernel.FreeConsole()


def run(name):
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

    # Ctrl-C, to every process in that console, as the key would send it.
    assert kernel.AttachConsole(shell.pid), ctypes.GetLastError()
    kernel.SetConsoleCtrlHandler(None, True)
    assert kernel.GenerateConsoleCtrlEvent(0, 0), ctypes.GetLastError()
    try:
        shell.wait(120)
    finally:
        said = text()
        kernel.FreeConsole()
        # Or the next run's processes are started deaf to Ctrl-C.
        kernel.SetConsoleCtrlHandler(None, False)
    assert "NOT MINING" not in said, "the node gave no template"
    assert "worker 0 failed" not in said, "the worker did not outlive Ctrl-C"
    assert "mining stopped" in said, "the miner did not stop in its own time"
    assert "Stopping the node" in said, "the node was left running"
    assert "BACK UP ITS KEY" in said, "the rewards' key was not found"
    return said


first, second = run("first"), run("second")
assert "Made a key" in first and "Made a key" not in second
assert "Installing" in first and "Installing" not in second
print("\nmine.ps1 set up, mined and stopped, twice")
