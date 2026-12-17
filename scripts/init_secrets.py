"""Создать отсутствующие файлы паролей PostgreSQL для Docker Compose."""

import argparse
import sys
from pathlib import Path


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    # Генератор также работает из чистого клона без установки пакета.
    sys.path.insert(0, str(root / "src"))
    from service_runtime.secrets import SecretError, initialize_secrets

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--directory",
        type=Path,
        default=root / ".secrets",
        help="каталог секретов (по умолчанию .secrets в корне проекта)",
    )
    args = parser.parse_args()
    try:
        initialize_secrets(args.directory)
    except SecretError as error:
        raise SystemExit(str(error)) from None
    except OSError:
        raise SystemExit("Не удалось создать файлы секретов") from None
    print("Файлы секретов ролей Orders DB и Payments DB готовы.")


if __name__ == "__main__":
    main()
