"""Опубликовать проверенный образ, сохранив содержимое существующих тегов."""

import base64
import hashlib
import http.client
import json
import os
import re
import subprocess
import sys
import tarfile
from urllib.parse import quote, urlencode

DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
MANIFEST_TYPES = (
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
)


def archived_config(archive_path: str) -> str:
    with tarfile.open(archive_path, "r:*") as archive:
        manifest_file = archive.extractfile("manifest.json")
        if manifest_file is None:
            raise SystemExit("В архиве отсутствует манифест образа")
        manifest = json.load(manifest_file)
        if len(manifest) != 1:
            raise SystemExit("Архив должен содержать один образ")
        config = archive.extractfile(manifest[0]["Config"])
        if config is None:
            raise SystemExit("В архиве отсутствует конфигурация образа")
        return "sha256:" + hashlib.sha256(config.read()).hexdigest()


def ghcr_get(path: str, authorization: str) -> tuple[int, str | None, bytes]:
    connection = http.client.HTTPSConnection("ghcr.io", timeout=30)
    try:
        connection.request(
            "GET",
            path,
            headers={
                "Authorization": authorization,
                "Accept": ", ".join(MANIFEST_TYPES),
            },
        )
        response = connection.getresponse()
        return (
            response.status,
            response.getheader("Docker-Content-Digest"),
            response.read(),
        )
    except OSError, http.client.HTTPException:
        raise SystemExit("Не удалось получить ответ от GHCR") from None
    finally:
        connection.close()


def registry_token(package: str, actor: str, credential: str) -> str:
    basic = base64.b64encode(f"{actor}:{credential}".encode()).decode("ascii")
    # При первой публикации запрашиваем область записи, доступ на чтение
    # несуществующего пакета сам по себе GHCR может отклонить.
    query = urlencode(
        {"service": "ghcr.io", "scope": f"repository:{package}:pull,push"}
    )
    status, _, body = ghcr_get(f"/token?{query}", f"Basic {basic}")
    if status != 200:
        raise SystemExit(f"GHCR не выдал токен доступа к пакету (HTTP {status})")
    token = json.loads(body).get("token")
    if not isinstance(token, str) or not token:
        raise SystemExit("GHCR вернул ответ без токена доступа")
    return token


def registry_manifest(package: str, tag: str, token: str) -> tuple[str, str] | None:
    reference = f"ghcr.io/{package}:{tag}"
    status, digest, body = ghcr_get(
        f"/v2/{quote(package, safe='/')}/manifests/{quote(tag, safe='')}",
        f"Bearer {token}",
    )
    if status == 404:
        try:
            codes = {entry["code"] for entry in json.loads(body)["errors"]}
        except ValueError, KeyError, TypeError:
            codes = set()
        if codes and codes <= {"MANIFEST_UNKNOWN", "NAME_UNKNOWN"}:
            return None
    if status != 200:
        raise SystemExit(f"Не удалось прочитать манифест {reference} (HTTP {status})")
    config = json.loads(body).get("config", {}).get("digest")
    if not isinstance(config, str) or not DIGEST.fullmatch(config):
        raise SystemExit(f"Тег {reference} не содержит конфигурацию одиночного образа")
    if digest is None or digest != "sha256:" + hashlib.sha256(body).hexdigest():
        raise SystemExit(f"GHCR вернул неверный digest манифеста {reference}")
    return config, digest


def publish_release(
    local_image: str,
    expected_id: str,
    archive_path: str,
    repository: str,
    version: str,
    revision: str,
) -> str:
    image_id = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", local_image], text=True
    ).strip()
    if not DIGEST.fullmatch(expected_id) or image_id != expected_id:
        raise SystemExit("Загруженный образ отличается от проверенного")
    # Docker с хранилищем containerd может возвращать digest манифеста в поле Id.
    config_id = archived_config(archive_path)

    if not repository.startswith("ghcr.io/"):
        raise SystemExit("Ожидается имя пакета GHCR")
    package = repository.removeprefix("ghcr.io/")
    actor = os.environ["GITHUB_ACTOR"]
    credential = os.environ.pop("GHCR_TOKEN")
    token = registry_token(package, actor, credential)
    tags = (version, f"sha-{revision}")
    missing: list[str] = []
    for tag in tags:
        manifest = registry_manifest(package, tag, token)
        if manifest is None:
            missing.append(tag)
        elif manifest[0] != config_id:
            raise SystemExit(f"Тег {repository}:{tag} уже занят другим образом")

    for tag in missing:
        reference = f"{repository}:{tag}"
        subprocess.run(["docker", "tag", local_image, reference], check=True)
        result = subprocess.run(
            ["docker", "push", reference], capture_output=True, check=False
        )
        if result.returncode:
            raise SystemExit(
                f"GHCR не принял публикацию {reference} (код {result.returncode})"
            )

    token = registry_token(package, actor, credential) if missing else token
    digests = set()
    for tag in tags:
        manifest = registry_manifest(package, tag, token)
        if manifest is None or manifest[0] != config_id:
            raise SystemExit(
                f"Тег {repository}:{tag} не указывает на проверенный образ"
            )
        digests.add(manifest[1])
    if len(digests) != 1:
        raise SystemExit("Версия и SHA указывают на разные манифесты")
    return digests.pop()


if __name__ == "__main__":
    print(publish_release(*sys.argv[1:]))
