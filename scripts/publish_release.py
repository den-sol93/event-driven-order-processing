"""Опубликовать проверенный образ, сохранив содержимое существующих тегов."""

import json
import re
import subprocess
import sys

DIGEST = re.compile(r"sha256:[0-9a-f]{64}")


def registry_config(reference: str) -> str | None:
    result = subprocess.run(
        ["docker", "buildx", "imagetools", "inspect", "--raw", reference],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        error = result.stderr.strip()
        if error.endswith((f"{reference}: not found", ": manifest unknown")):
            return None
        raise SystemExit(f"Не удалось проверить существование тега {reference}")
    config = json.loads(result.stdout).get("config", {}).get("digest")
    if not isinstance(config, str) or not DIGEST.fullmatch(config):
        raise SystemExit(f"Тег {reference} не содержит конфигурацию одиночного образа")
    return config


def publish_release(
    local_image: str, expected_id: str, repository: str, version: str, revision: str
) -> str:
    image_id = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", local_image], text=True
    ).strip()
    if not DIGEST.fullmatch(expected_id) or image_id != expected_id:
        raise SystemExit("Загруженный образ отличается от проверенного")

    references = (f"{repository}:{version}", f"{repository}:sha-{revision}")
    missing: list[str] = []
    for reference in references:
        config = registry_config(reference)
        if config is None:
            missing.append(reference)
        elif config != image_id:
            raise SystemExit(f"Тег {reference} уже занят другим образом")

    for reference in missing:
        subprocess.run(["docker", "tag", image_id, reference], check=True)
        subprocess.run(["docker", "push", reference], stdout=sys.stderr, check=True)

    digests = set()
    for reference in references:
        if registry_config(reference) != image_id:
            raise SystemExit(f"Тег {reference} не указывает на проверенный образ")
        digest = subprocess.check_output(
            [
                "docker",
                "buildx",
                "imagetools",
                "inspect",
                "--format",
                "{{.Manifest.Digest}}",
                reference,
            ],
            text=True,
        ).strip()
        if not DIGEST.fullmatch(digest):
            raise SystemExit(f"Не удалось определить digest тега {reference}")
        digests.add(digest)
    if len(digests) != 1:
        raise SystemExit("Версия и SHA указывают на разные манифесты")
    return digests.pop()


if __name__ == "__main__":
    print(publish_release(*sys.argv[1:]))
