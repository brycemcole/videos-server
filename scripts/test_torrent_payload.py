"""Offline torrentd smoke test with two generated local files and no external torrent."""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time


def bencode(value):
    if isinstance(value, int):
        return f"i{value}e".encode()
    if isinstance(value, bytes):
        return str(len(value)).encode() + b":" + value
    if isinstance(value, list):
        return b"l" + b"".join(map(bencode, value)) + b"e"
    return b"d" + b"".join(bencode(k) + bencode(v) for k, v in sorted(value.items())) + b"e"


def test(binary):
    with tempfile.TemporaryDirectory(prefix="torrentd-payload-") as tmp:
        root = Path(tmp)
        path = root / "control.sock"
        pack = root / "fixture"
        pack.mkdir()
        payloads = {b"episode-1.mp4": b"a" * 16384, b"episode-2.mp4": b"b" * 16384}
        for name, data in payloads.items():
            (pack / name.decode()).write_bytes(data)
        info = {
            b"files": [{b"length": len(data), b"path": [name]} for name, data in payloads.items()],
            b"name": b"fixture", b"piece length": 16384, b"private": 1,
            b"pieces": b"".join(hashlib.sha1(data).digest() for data in payloads.values()),
        }
        digest = hashlib.sha1(bencode(info)).hexdigest()
        (root / f"{digest}.torrent").write_bytes(bencode({b"info": info}))
        env = {**os.environ, "TORRENT_INTERFACE": "lo",
               "TORRENT_LISTEN_PORT": "0", "CACHE_MIN_FREE_GB": "0"}
        proc = subprocess.Popen([binary, tmp, str(path)], env=env)
        try:
            for _ in range(100):
                if path.exists() or proc.poll() is not None:
                    break
                time.sleep(0.05)
            def assert_payloads():
                for name, data in payloads.items():
                    assert (pack / name.decode()).read_bytes() == data, f"payload changed: {name!r}"

            with socket.socket(socket.AF_UNIX) as client:
                client.settimeout(10)
                client.connect(str(path))
                with client.makefile("rwb") as io:
                    def command(name, **kwargs):
                        io.write(json.dumps({"id": 1, "cmd": name, "info_hash": digest, **kwargs}).encode() + b"\n")
                        io.flush()
                        result = json.loads(io.readline())
                        assert result["ok"], result
                        return result["result"]

                    added = command("add_torrent", file_indexes=[0, 1], primary=0)
                    assert added["has_metadata"], added
                    command("discard_file", file_index=0)
                    assert_payloads()
                    command("remove_torrent")
                    assert_payloads()
        finally:
            if proc.poll() is None:
                proc.terminate()
            assert proc.wait(timeout=15) == 0, "torrentd did not shut down cleanly"
    print("torrentd deselection and detach both retained the two fixture payloads")


if __name__ == "__main__":
    test(sys.argv[1])
