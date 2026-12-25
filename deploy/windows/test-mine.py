"""Runs mine.ps1 on a Windows machine with WSL, as a user would: in a console
of its own, until it mines Nexus through the node it set up, then Ctrl-C.

    python test-mine.py <folder with the two executables>

It joins the real network, searching on the processor.
"""
import ctypes, os, pathlib, subprocess, sys, tempfile, time

here = pathlib.Path(__file__).parent
# A user name with a space in it puts one in every path the script uses.
home = pathlib.Path(tempfile.mkdtemp()) / "Ada Lovelace"
home.mkdir()
log = home / "mine.log"
with log.open("wb") as out:
    shell = subprocess.Popen(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
         str(here / "mine.ps1"), "-Cpu", "-Bin", sys.argv[1]],
        stdout=out, stderr=subprocess.STDOUT, creationflags=subprocess.CREATE_NEW_CONSOLE,
        env={**os.environ, "LOCALAPPDATA": str(home)})

shown = 0
def text():
    global shown
    said = log.read_bytes().decode("utf-8", "replace")
    print(said[shown:], end="", flush=True)
    shown = len(said)
    return said

def wait(what, condition, seconds):
    deadline = time.time() + seconds
    while not condition():
        if time.time() > deadline:
            sys.exit(f"timed out: {what}")
        time.sleep(1)

def mining():
    if "recipients: Nexus=" in text():
        return True
    if shell.poll() is not None:
        sys.exit(f"mine.ps1 exited with {shell.returncode} before mining")

wait("mining", mining, 1500)
time.sleep(20)  # a template fetched, the worker searching it

# Ctrl-C, to every process in that console, as the key would send it.
kernel = ctypes.windll.kernel32
kernel.FreeConsole()
assert kernel.AttachConsole(shell.pid), ctypes.GetLastError()
kernel.SetConsoleCtrlHandler(None, True)
assert kernel.GenerateConsoleCtrlEvent(0, 0), ctypes.GetLastError()
wait("the script to stop", lambda: shell.poll() is not None, 120)

said = text()
assert "NOT MINING" not in said, "the node gave no template"
assert "worker 0 failed" not in said, "the worker did not outlive Ctrl-C"
assert "mining stopped" in said, "the miner did not stop in its own time"
assert "Stopping the node" in said, "the node was left running"
print("\nmine.ps1 set up, mined and stopped")
