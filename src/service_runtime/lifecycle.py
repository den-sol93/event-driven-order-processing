"""Управление фоновыми задачами и завершение начатой работы при остановке."""

import asyncio
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Sequence
from contextlib import asynccontextmanager
from typing import Any

WORK_DRAIN_SECONDS = 5.0
logger = logging.getLogger(__name__)

type Worker = Callable[[], Coroutine[Any, Any, None]]


class Lifecycle:
    def __init__(self) -> None:
        self.started = False
        self.failed = False
        self.stopping = asyncio.Event()

    @property
    def ready(self) -> bool:
        return self.started and not self.stopping.is_set()

    @asynccontextmanager
    async def running(
        self, check_database: Callable[[], Awaitable[None]], workers: Sequence[Worker]
    ) -> AsyncIterator[None]:
        try:
            await check_database()
            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(worker()) for worker in workers]
                self.started = True
                try:
                    yield
                finally:
                    self.stopping.set()
                    if tasks:
                        _, pending = await asyncio.wait(
                            tasks, timeout=WORK_DRAIN_SECONDS
                        )
                        if pending:
                            logger.warning("Background work exceeded shutdown deadline")
                        for task in pending:
                            task.cancel()
        except Exception:
            self.failed = True
            raise
