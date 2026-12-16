"""Проверки первого выпуска и защиты существующих тегов GHCR."""

import hashlib
import importlib
from unittest.mock import Mock, call

import pytest

release = importlib.import_module("scripts.publish_release")
PACKAGE = "den-sol93/event-driven-order-processing"
REPOSITORY = f"ghcr.io/{PACKAGE}"
IMAGE_ID = "sha256:" + "1" * 64
CONFIG_ID = "sha256:" + "2" * 64
DIGEST = "sha256:" + "3" * 64
REVISION = "4" * 40


def test_token_request_covers_first_push(monkeypatch: pytest.MonkeyPatch) -> None:
    request = Mock(return_value=(200, None, b'{"token":"test-registry-token"}'))
    monkeypatch.setattr(release, "ghcr_get", request)
    assert (
        release.registry_token(PACKAGE, "actor", "test-token") == "test-registry-token"
    )
    assert "pull%2Cpush" in request.call_args.args[0]
    request.return_value = (403, None, b'{"token":"test-token"}')
    with pytest.raises(SystemExit, match="HTTP 403") as error:
        release.registry_token(PACKAGE, "actor", "test-token")
    assert "test-token" not in str(error.value)


@pytest.mark.parametrize("code", ["MANIFEST_UNKNOWN", "NAME_UNKNOWN"])
def test_only_confirmed_missing_manifest_allows_creation(
    monkeypatch: pytest.MonkeyPatch, code: str
) -> None:
    body = ('{"errors":[{"code":"' + code + '"}]}').encode()
    request = Mock(return_value=(404, None, body))
    monkeypatch.setattr(release, "ghcr_get", request)
    assert release.registry_manifest(PACKAGE, "1.0.0", "test-token") is None


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (401, b'{"errors":[{"code":"UNAUTHORIZED"}]}'),
        (403, b'{"errors":[{"code":"DENIED"}]}'),
        (404, b'{"errors":[{"code":"DENIED"}]}'),
        (404, b"Not Found"),
        (429, b""),
    ],
)
def test_registry_errors_never_allow_creation(
    monkeypatch: pytest.MonkeyPatch, status: int, body: bytes
) -> None:
    monkeypatch.setattr(release, "ghcr_get", Mock(return_value=(status, None, body)))
    with pytest.raises(SystemExit, match=f"HTTP {status}"):
        release.registry_manifest(PACKAGE, "1.0.0", "test-token")


def test_manifest_digest_covers_exact_response_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    body = ('{"config":{"digest":"' + CONFIG_ID + '"}}\n').encode()
    digest = "sha256:" + hashlib.sha256(body).hexdigest()
    request = Mock(return_value=(200, digest, body))
    monkeypatch.setattr(release, "ghcr_get", request)
    assert release.registry_manifest(PACKAGE, "1.0.0", "test-token") == (
        CONFIG_ID,
        digest,
    )
    request.return_value = (200, DIGEST, body)
    with pytest.raises(SystemExit, match="неверный digest"):
        release.registry_manifest(PACKAGE, "1.0.0", "test-token")


@pytest.fixture
def publish_environment(monkeypatch: pytest.MonkeyPatch) -> Mock:
    monkeypatch.setenv("GITHUB_ACTOR", "actor")
    monkeypatch.setenv("GHCR_TOKEN", "test-token")
    monkeypatch.setattr(
        release, "registry_token", Mock(return_value="test-registry-token")
    )
    monkeypatch.setattr(release, "archived_config", Mock(return_value=CONFIG_ID))
    monkeypatch.setattr(release.subprocess, "check_output", Mock(return_value=IMAGE_ID))
    runner = Mock(return_value=Mock(returncode=0))
    monkeypatch.setattr(release.subprocess, "run", runner)
    return runner


@pytest.mark.parametrize(
    "published_version,published_sha", [(False, False), (True, False), (True, True)]
)
def test_publish_creates_missing_tags_and_preserves_existing_ones(
    monkeypatch: pytest.MonkeyPatch,
    publish_environment: Mock,
    published_version: bool,
    published_sha: bool,
) -> None:
    known = (CONFIG_ID, DIGEST)
    preflight = [
        known if published else None for published in (published_version, published_sha)
    ]
    manifest = Mock(side_effect=[*preflight, known, known])
    monkeypatch.setattr(release, "registry_manifest", manifest)
    assert (
        release.publish_release(
            "local", IMAGE_ID, "archive", REPOSITORY, "1.0.0", REVISION
        )
        == DIGEST
    )
    expected = []
    for tag, published in zip(
        ("1.0.0", f"sha-{REVISION}"), (published_version, published_sha), strict=True
    ):
        if not published:
            reference = f"{REPOSITORY}:{tag}"
            expected.extend(
                [
                    call(["docker", "tag", "local", reference], check=True),
                    call(
                        ["docker", "push", reference], capture_output=True, check=False
                    ),
                ]
            )
    assert publish_environment.call_args_list == expected


def test_conflict_prevents_writing_either_tag(
    monkeypatch: pytest.MonkeyPatch, publish_environment: Mock
) -> None:
    monkeypatch.setattr(
        release, "registry_manifest", Mock(side_effect=[None, (IMAGE_ID, DIGEST)])
    )
    with pytest.raises(SystemExit, match="уже занят другим образом"):
        release.publish_release(
            "local", IMAGE_ID, "archive", REPOSITORY, "1.0.0", REVISION
        )
    publish_environment.assert_not_called()


def test_different_digests_cannot_be_reported_as_one_release(
    monkeypatch: pytest.MonkeyPatch, publish_environment: Mock
) -> None:
    known = (CONFIG_ID, DIGEST)
    other = (CONFIG_ID, IMAGE_ID)
    monkeypatch.setattr(
        release, "registry_manifest", Mock(side_effect=[known, other, known, other])
    )
    with pytest.raises(SystemExit, match="разные манифесты"):
        release.publish_release(
            "local", IMAGE_ID, "archive", REPOSITORY, "1.0.0", REVISION
        )
    publish_environment.assert_not_called()
