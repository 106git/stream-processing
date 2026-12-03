"""Linux process test for SIGTERM drain and SIGKILL journal recovery."""
import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def check(executable):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        env = dict(os.environ, PULSESTREAM_ADDR=f"127.0.0.1:{port}",
                   PULSESTREAM_DATA=tmp, PULSESTREAM_WORKERS="2")
        def request(method, path, body=None):
            with_socket = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            try:
                with_socket.request(method, path, body, {"Content-Type": "application/json"})
                response = with_socket.getresponse()
                response.read()
                return response.status
            finally:
                with_socket.close()

        def launch():
            return subprocess.Popen([str(Path(executable).resolve())], env=env)

        def ready():
            until = time.monotonic() + 10
            while time.monotonic() < until:
                try:
                    if request("GET", "/healthz") == 204:
                        return
                except OSError:
                    time.sleep(.02)
            raise AssertionError("service did not start")

        accepted = 0
        for sig in (signal.SIGKILL, signal.SIGTERM):
            proc = launch()
            try:
                ready()
                for index in range(100):
                    status = request("POST", "/v1/events", json.dumps({
                        "id": f"{sig.name.lower()}-{index}", "data": {"index": index},
                    }))
                    assert status == 202, status
                    accepted += 1
                proc.send_signal(sig)
                assert proc.wait(timeout=15) == (0 if sig == signal.SIGTERM else -sig)
                if sig == signal.SIGTERM:
                    assert len(list(root.glob("*.done"))) == accepted
                    assert not list(root.glob("*.dead"))
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
        print(f"Reconciled {accepted} acknowledgements after SIGKILL restart and SIGTERM drain.")


if __name__ == "__main__":
    check(sys.argv[1])
