"""Exercise two SDK 5 publishers, the recorder and optionally an independent Julia client."""
import argparse
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import time
from contextlib import ExitStack

HERE = Path(__file__).resolve().parent
SOCKET = "recorder-test"


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def test(root, binaries, bindings):
    env = dict(os.environ, XDG_RUNTIME_DIR=str(root), PIPEWIREAO_RUNTIME_DIR=str(root),
               PIPEWIREAO_REMOTE=SOCKET, TMPDIR=str(root), JULIA_LOAD_PATH="@:@stdlib")
    with ExitStack() as stack:
        def start(*args, **kw):
            p = subprocess.Popen(args, env=env, **kw)
            stack.callback(stop, p)
            return p

        def link(*args):
            return subprocess.check_output(["pwao-link", "-r", SOCKET, *args],
                                           text=True, timeout=3, env=env)

        server = start("pipewire-ao", "-c", HERE / "private.conf")
        until = time.monotonic() + 5
        while not (root / SOCKET).is_socket():
            if server.poll() is not None or time.monotonic() > until:
                raise RuntimeError("private core unavailable")
            time.sleep(0.02)
        grid = start(binaries / "examples/source", "grid")
        trace = start(binaries / "examples/source", "trace")
        run = root / "run"
        recorder = start(binaries / "record-stream", HERE.parent / "examples/two-feeds.json",
                         run, SOCKET, "stdin", stdin=subprocess.PIPE)
        names = ("grid", "trace")
        until = time.monotonic() + 4
        while True:
            ports = link("-io").splitlines()
            if all(f"source.{n}:output" in ports and f"record.{n}:input" in ports for n in names):
                break
            if time.monotonic() > until or recorder.poll() is not None:
                raise RuntimeError(f"ports unavailable: {ports}")
            time.sleep(0.03)
        for n in names:
            link(f"source.{n}:output", f"record.{n}:input")
        reader = None
        if bindings:
            reader = start("julia", "--startup-file=no", "-O1", f"--project={bindings}",
                           HERE / "reader.jl", run, text=True, stdout=subprocess.PIPE)
            if not select.select([reader.stdout], [], [], 120)[0] or reader.stdout.readline().strip() != "observed":
                raise RuntimeError("failed live comparison")
        else:
            # Wait for a seal on each feed before disconnecting one publisher.
            deadline = time.monotonic() + 10
            while not all(any((run / "dataset" / n).rglob("*.vortex")) for n in names):
                if recorder.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("missing sealed files")
                time.sleep(0.05)
        stop(grid)
        time.sleep(0.5)
        recorder.communicate(b"stop\n", timeout=12)
        if recorder.returncode or trace.poll() is not None:
            raise RuntimeError("capture failed")
        if reader:
            output, _ = reader.communicate(timeout=90)
            print(output)
            if reader.returncode:
                raise RuntimeError("failed sealed comparison")
        receipts = json.loads((run / "stop.json").read_text())
        assert sorted(entry["name"] for entry in receipts) == list(names)
        for entry in receipts:
            assert entry["sequence_discontinuities"] == 0
            assert 0 < entry["offered"] == entry["accepted"] == entry["durable"]
            assert entry["invalid"] == entry["full"] == entry["rejected"] == 0
            assert entry["buffered"] == entry["discarded"] == 0
            assert entry["released"] == entry["written"] == entry["published"] == entry["durable"]
            assert not entry["source_tail_known"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binaries", type=Path)
    parser.add_argument("bindings", type=Path, nargs="?")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(dir="/dev/shm") as directory:
        test(Path(directory), args.binaries.resolve(), args.bindings and args.bindings.resolve())
