"""Locate single-output Bazel targets without workspace convenience symlinks."""
import os
from pathlib import Path
import subprocess


def artifact(package, name):
    bazel = os.environ.get("BAZEL", "bazel")
    subprocess.run([bazel, "build", f"//{package}:{name}"], check=True)
    output = subprocess.check_output([bazel, "info", "bazel-bin"], text=True).strip()
    return (Path(output) / package / name).resolve(strict=True)
