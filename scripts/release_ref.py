"""Проверить версию и принадлежность коммита истории origin/main."""

import os
import re
import subprocess
import sys
from pathlib import Path

VERSION_TAG = re.compile(r"v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)")


def main(tag: str, event_sha: str) -> None:
    if not VERSION_TAG.fullmatch(tag) or len(tag.removeprefix("v")) > 128:
        raise SystemExit("Ожидается релизный тег формата vMAJOR.MINOR.PATCH")
    if not re.fullmatch(r"[0-9a-f]{40}", event_sha):
        raise SystemExit("Ожидается полный SHA события релиза")
    revision = subprocess.check_output(
        ["git", "rev-parse", "--verify", f"{event_sha}^{{commit}}"], text=True
    ).strip()
    result = subprocess.run(
        ["git", "merge-base", "--is-ancestor", revision, "origin/main"], check=False
    )
    if result.returncode:
        raise SystemExit("Релизный коммит должен входить в историю origin/main")

    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
        output.write(f"revision={revision}\nversion={tag.removeprefix('v')}\n")


if __name__ == "__main__":
    main(*sys.argv[1:])
