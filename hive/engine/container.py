"""Run the engine in a container (podman first, docker second; decided per host from what is installed).

The container holds only the engine package and git. The job workspace is bind-mounted
read-write (the engine writes the verdict artifact there and pushes from it), the
host signing key is mounted read-only at a fixed path, and the network is the host's
so the push to the private remote and the localhost MCP endpoint both work. The
reviewer model runs OUTSIDE the container and talks to the engine over MCP.

Nothing here is invoked unless ``HIVE_REVIEW_ENGINE_CONTAINER=1``.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

IMAGE = "localhost/hive-engine"
KEY_MOUNT = "/run/hive-engine/host.key"
WORK_MOUNT = "/work"
#: The engine's Containerfile, one of the four product images (PRODUCT-RELEASE-PLAN-20261111 5.1), relative to
#: the repository root. It installs the wheel ``deploy/images/build.sh`` stages under ``<context>/wheel/``.
CONTAINERFILE = Path("deploy") / "images" / "hive-engine.Containerfile"


def detect_runtime(env: dict | None = None) -> str | None:
    """``podman`` or ``docker`` (whichever is installed, podman preferred), else None."""
    env = os.environ if env is None else env
    forced = str(env.get("HIVE_ENGINE_RUNTIME") or "").strip()
    if forced:
        return forced if shutil.which(forced) else None
    for name in ("podman", "docker"):
        if shutil.which(name):
            return name
    return None


def image_tag(version: str) -> str:
    return f"{IMAGE}:{version.split('/')[-1]}"


def build_image(
    runtime: str, repo_root: Path, tag: str, *, context: Path, timeout: int = 900
) -> subprocess.CompletedProcess:
    """Build the engine image from a context ``deploy/images/build.sh`` staged (``wheel/`` holds the wheel).

    ``build.sh`` is the build: it builds the wheel once, every image from it, and runs the selftest. This
    is the single-image form of the same command, for a host that already has a staged context.
    """
    return subprocess.run(
        [
            runtime,
            "build",
            "-q",
            "--network",
            "host",
            "-t",
            tag,
            "-f",
            str(Path(repo_root) / CONTAINERFILE),
            str(context),
        ],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def image_present(runtime: str, tag: str) -> bool:
    out = subprocess.run([runtime, "image", "exists", tag], capture_output=True, check=False)
    if out.returncode in (0, 1) and runtime == "podman":
        return out.returncode == 0
    out = subprocess.run([runtime, "image", "inspect", tag], capture_output=True, check=False)
    return out.returncode == 0


def run_args(
    runtime: str,
    tag: str,
    *,
    workdir: str,
    key_file: str | None,
    name: str,
    env: dict[str, str] | None = None,
    extra_mounts: list[tuple[str, str, str]] | None = None,
) -> list[str]:
    """The ``run`` argv: rootless, host network (localhost MCP + private remote), workdir rw, key ro."""
    args = [
        runtime,
        "run",
        "--rm",
        "--name",
        name,
        "--network=host",
        "--security-opt=no-new-privileges",
        "--cap-drop=ALL",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,size=64m",
        "-v",
        f"{workdir}:{WORK_MOUNT}:rw",
        "-w",
        WORK_MOUNT,
    ]
    # run as the worker's own uid/gid: the workspace and the key are its files, and the image user (1000)
    # is not necessarily that uid. keep-id (podman) maps the host uid 1:1; --user then runs as it.
    uid, gid = os.getuid(), os.getgid()
    if runtime == "podman":
        args.insert(2, "--userns=keep-id")
    args += ["--user", f"{uid}:{gid}", "-e", "HOME=/tmp"]
    if key_file:
        args += [
            "-v",
            f"{key_file}:{KEY_MOUNT}:ro",
            "-e",
            f"HIVE_ENGINE_KEY_FILE={KEY_MOUNT}",
        ]
    for src, dst, mode in extra_mounts or []:
        args += ["-v", f"{src}:{dst}:{mode}"]
    for k, v in sorted((env or {}).items()):
        args += ["-e", f"{k}={v}"]
    args.append(tag)
    return args
