"""Convenience launcher to run 1 Master + N Data Nodes locally as separate processes."""

from __future__ import annotations

import argparse
import os
import shutil
import signal
import subprocess
import sys
import time


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a local DFS-X cluster without Docker.")
    parser.add_argument("--nodes", type=int, default=3, help="Number of DataNodes to start (default: 3)")
    parser.add_argument("--master-port", type=int, default=8000, help="Master HTTP port (default: 8000)")
    parser.add_argument("--base-port", type=int, default=8001, help="Starting DataNode port (default: 8001)")
    parser.add_argument("--data-root", type=str, default="./data", help="Root folder for local data")
    parser.add_argument("--clean", action="store_true", help="Remove existing local data directory before starting")
    args = parser.parse_args()

    if args.nodes < 1:
        raise SystemExit("--nodes must be >= 1")

    if args.clean and os.path.exists(args.data_root):
        shutil.rmtree(args.data_root)

    procs: list[subprocess.Popen[bytes]] = []
    base_env = os.environ.copy()

    def _shutdown(*_a: object) -> None:
        print("\nStopping local DFS-X cluster...")
        for p in reversed(procs):
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    master_env = base_env.copy()
    master_env["DFSX_HTTP_HOST"] = "127.0.0.1"
    master_env["DFSX_HTTP_PORT"] = str(args.master_port)
    master_env["DFSX_MASTER_DATA_DIR"] = os.path.join(args.data_root, "master")

    print(f"Starting Master on http://127.0.0.1:{args.master_port} ...")
    procs.append(subprocess.Popen([sys.executable, "-m", "src.master.main"], env=master_env))
    time.sleep(1.5)

    for idx in range(1, args.nodes + 1):
        port = args.base_port + idx - 1
        node_id = f"datanode-{idx}"
        dn_env = base_env.copy()
        dn_env["DFSX_NODE_ID"] = node_id
        dn_env["DFSX_ADVERTISE_HOST"] = "127.0.0.1"
        dn_env["DFSX_DATANODE_HOST"] = "127.0.0.1"
        dn_env["DFSX_DATANODE_PORT"] = str(port)
        dn_env["DFSX_MASTER_URL"] = f"http://127.0.0.1:{args.master_port}"
        dn_env["DFSX_DATA_DIR"] = os.path.join(args.data_root, node_id)
        print(f"Starting {node_id} on http://127.0.0.1:{port} ...")
        procs.append(subprocess.Popen([sys.executable, "-m", "src.datanode.main"], env=dn_env))

    print("Cluster running. Press Ctrl+C to stop all nodes.")
    while True:
        time.sleep(1.0)
        for p in procs:
            if p.poll() is not None:
                print(f"A process exited unexpectedly with code {p.returncode}. Shutting down.")
                _shutdown()


if __name__ == "__main__":
    main()
