"""Run on each dedicated Linux worker. Emit a non-secret, read-only NVMe inventory."""
import argparse
import json
import socket
import subprocess
import time
from pathlib import Path


def output(*args):
    return subprocess.check_output(args, text=True).strip()


def collect(path, interface):
    path = Path(path).resolve(strict=True)
    device = output("findmnt", "-n", "-o", "SOURCE", "--target", str(path))
    mount = output("findmnt", "-n", "-o", "TARGET", "--target", str(path))
    disks = json.loads(output("lsblk", "--json", "--inverse", "--list", "--bytes",
                              "--output", "NAME,TYPE,TRAN,MODEL,SIZE", device))["blockdevices"]
    physical = [d for d in disks if d["type"] == "disk"]
    if not physical or any(d["tran"] != "nvme" for d in physical):
        raise ValueError("All storage devices must resolve to NVMe")
    mem_kib = int(Path("/proc/meminfo").read_text().split("MemTotal:")[1].split()[0])
    speed = int((Path("/sys/class/net") / interface / "speed").read_text())
    addresses = {r[4][0] for r in socket.getaddrinfo(socket.gethostname(), None)}
    addresses.update(output("hostname", "-I").split())
    return dict(captured_at=int(time.time()), hosts=sorted(addresses | {socket.gethostname()}),
                path=str(path), mount=mount, disks=physical, cpu_cores=int(output("nproc")),
                memory_bytes=mem_kib * 1024, network_mbps=speed, interface=interface)


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("storage_root_path")
    cli.add_argument("network_interface")
    args = cli.parse_args()
    print(json.dumps(collect(args.storage_root_path, args.network_interface)))
