"""Callbacks for the daily pipeline. Kept out of the DAG file so the triggerer can import them."""

import logging

log = logging.getLogger(__name__)


async def deadline_missed(context: dict, **kwargs: object) -> None:
    log.warning("daily_pipeline missed its deadline: %s", context)
