"""Проверка кодировки и окончаний строк текстовых файлов репозитория."""

import codecs
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TEXT_NAMES = {
    ".dockerignore",
    ".editorconfig",
    ".env.example",
    ".gitattributes",
    ".gitignore",
    ".python-version",
    "Dockerfile",
    "uv.lock",
}
TEXT_SUFFIXES = {
    ".ini",
    ".json",
    ".mako",
    ".md",
    ".ps1",
    ".py",
    ".sh",
    ".sql",
    ".toml",
    ".yaml",
    ".yml",
}


def test_repository_text_is_utf8_without_bom_and_uses_lf() -> None:
    result = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=ROOT,
        capture_output=True,
        check=True,
    )
    files = {Path(name) for name in result.stdout.decode("utf-8").split("\0") if name}
    text_files = {
        file
        for file in files
        if file.name in TEXT_NAMES or file.suffix in TEXT_SUFFIXES
    }
    assert text_files
    errors = []
    for file in sorted(text_files):
        data = (ROOT / file).read_bytes()
        try:
            data.decode("utf-8")
        except UnicodeDecodeError:
            errors.append(f"{file}: invalid UTF-8")
        if data.startswith(codecs.BOM_UTF8) or b"\r" in data or b"\x00" in data:
            errors.append(f"{file}: contains a BOM, CR or NUL")
        if not data.endswith(b"\n") or data.endswith(b"\n\n"):
            errors.append(f"{file}: expected one final newline")
    if errors:
        pytest.fail("\n".join(errors))
