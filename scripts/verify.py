"""Запуск проверок репозитория текущим интерпретатором Python."""

import subprocess
import sys
from pathlib import Path


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    checks = (
        ("ruff", "check", "."),
        ("ruff", "format", "--check", "."),
        ("mypy", "."),
        ("pytest", "-q", "--cov", "--cov-report=term-missing"),
    )
    failed = False
    for args in checks:
        print(f"Running {' '.join(args)}", flush=True)
        result = subprocess.run([sys.executable, "-m", *args], cwd=root, check=False)
        failed |= result.returncode != 0
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
