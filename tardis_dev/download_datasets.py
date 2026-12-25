import asyncio
import logging
import os
import re
import unicodedata
import urllib.parse
from datetime import datetime, timedelta
from functools import partial
from itertools import islice
from time import time
from typing import Callable, Iterable, Literal, Optional, Sequence

import dateutil.parser

from tardis_dev._http import create_session, download_dataset_file
from tardis_dev._options import DEFAULT_DATASETS_ENDPOINT

logger = logging.getLogger(__name__)


def default_file_name(exchange: str, data_type: str, date: datetime, symbol: str, format: str) -> str:
    sanitized_symbol = re.sub(r'[:\\/?*<>|"]', "-", symbol)
    return f"{exchange}_{data_type}_{date.strftime('%Y-%m-%d')}_{sanitized_symbol}.{format}.gz"


def download_datasets(
    exchange: str,
    data_types: Sequence[str],
    symbols: Sequence[str],
    from_date: str,
    to_date: str,
    *,
    api_key: str = "",
    download_dir: str = "./datasets",
    endpoint: str = DEFAULT_DATASETS_ENDPOINT,
    timeout: int = 30 * 60,
    http_proxy: Optional[str] = None,
    format: Literal["csv"] = "csv",
    concurrency: int = 20,
    concurrent_symbols: bool = False,
    get_filename: Callable[[str, str, datetime, str, str], str] = default_file_name,
    skip_if_exists: bool = True,
    verify_md5: bool = False,
) -> None:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        asyncio.run(
            download_datasets_async(
                exchange=exchange,
                data_types=data_types,
                symbols=symbols,
                from_date=from_date,
                to_date=to_date,
                api_key=api_key,
                download_dir=download_dir,
                endpoint=endpoint,
                timeout=timeout,
                http_proxy=http_proxy,
                format=format,
                concurrency=concurrency,
                concurrent_symbols=concurrent_symbols,
                get_filename=get_filename,
                skip_if_exists=skip_if_exists,
                verify_md5=verify_md5,
            )
        )
        return

    raise RuntimeError(
        "download_datasets() cannot be called from a running event loop. Use download_datasets_async() instead."
    )


async def download_datasets_async(
    exchange: str,
    data_types: Sequence[str],
    symbols: Sequence[str],
    from_date: str,
    to_date: str,
    *,
    api_key: str = "",
    download_dir: str = "./datasets",
    endpoint: str = DEFAULT_DATASETS_ENDPOINT,
    timeout: int = 30 * 60,
    http_proxy: Optional[str] = None,
    format: Literal["csv"] = "csv",
    concurrency: int = 20,
    concurrent_symbols: bool = False,
    get_filename: Callable[[str, str, datetime, str, str], str] = default_file_name,
    skip_if_exists: bool = True,
    verify_md5: bool = False,
) -> None:
    if concurrency < 1:
        raise ValueError("Invalid 'concurrency' argument. Please provide value greater than 0.")

    start_date = _parse_date("from_date", from_date)
    end_date = _parse_date("to_date", to_date)
    days_count_to_fetch = int((end_date - start_date).total_seconds() // timedelta(days=1).total_seconds())
    if days_count_to_fetch < 1:
        raise ValueError(
            "Invalid 'from_date' and 'to_date' arguments combination. 'to_date' must be later than 'from_date'."
        )

    # One limit for all files and their ranges, so splitting files into ranges doesn't add connections.
    request_slots = asyncio.Semaphore(concurrency)
    # Storage redirects get their own session, so the API key is never sent to storage.
    async with await create_session(api_key, timeout) as session, await create_session("", timeout) as storage_session:
        download = partial(
            _download_dataset_if_needed,
            session=session,
            storage_session=storage_session,
            request_slots=request_slots,
            exchange=exchange,
            format=format,
            endpoint=endpoint,
            download_dir=download_dir,
            get_filename=get_filename,
            skip_if_exists=skip_if_exists,
            http_proxy=http_proxy,
            verify_md5=verify_md5,
        )

        async def download_batch(files: Iterable[tuple[str, str, datetime]]):
            pending = set()
            try:
                for symbol, data_type, date in files:
                    while len(pending) >= concurrency:
                        done, waiting = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                        for task in done:
                            task.result()
                        pending = waiting
                    pending.add(asyncio.create_task(download(symbol=symbol, data_type=data_type, date=date)))
                await asyncio.gather(*pending)
            except BaseException:
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                raise

        # Custom names and symbols that sanitize to the same filename need ordered writes.
        if (
            concurrent_symbols
            and days_count_to_fetch == 1
            and get_filename is default_file_name
            and concurrency > 1
            and isinstance(data_types, Sequence)
            and isinstance(symbols, Sequence)
            and len(data_types) == 1
            and len(symbols) > 2
        ):
            (data_type,) = data_types
            names = (default_file_name(exchange, data_type, start_date, _normalize_symbol(s), format) for s in symbols)
            if len({unicodedata.normalize("NFC", name).casefold() for name in names}) == len(symbols):
                remaining = map(_normalize_symbol, symbols)
                # Check access with the first missing file before starting more requests.
                for symbol in remaining:
                    if await download(symbol=symbol, data_type=data_type, date=start_date):
                        break
                # Redirects count the whole file towards the transfer limit. Keep the results of
                # already charged downloads, but never start another batch after a failure.
                while batch := list(islice(remaining, concurrency)):
                    results = await asyncio.gather(
                        *(download(symbol=s, data_type=data_type, date=start_date) for s in batch),
                        return_exceptions=True,
                    )
                    for result in results:
                        if isinstance(result, BaseException):
                            raise result
                return

        for symbol in map(_normalize_symbol, symbols):
            for data_type in data_types:
                logger.debug("download started for %s %s %s from %s to %s", exchange, data_type, symbol, from_date, to_date)
                start_time = time()
                # Check both ends of each range before downloading the intervening days.
                if days_count_to_fetch > 1:
                    await download(
                        symbol=symbol, data_type=data_type, date=start_date + timedelta(days=days_count_to_fetch - 1)
                    )
                await download(symbol=symbol, data_type=data_type, date=start_date)
                await download_batch(
                    (symbol, data_type, start_date + timedelta(days=offset)) for offset in range(1, days_count_to_fetch - 1)
                )
                logger.debug(
                    "download finished for %s %s %s from %s to %s in %.2fs",
                    exchange,
                    data_type,
                    symbol,
                    from_date,
                    to_date,
                    time() - start_time,
                )


def _normalize_symbol(symbol: str) -> str:
    return symbol.replace(":", "-").replace("/", "-").upper()


async def _download_dataset_if_needed(
    *,
    session,
    storage_session,
    request_slots: asyncio.Semaphore,
    exchange: str,
    data_type: str,
    date: datetime,
    symbol: str,
    format: str,
    endpoint: str,
    download_dir: str,
    get_filename: Callable[[str, str, datetime, str, str], str],
    skip_if_exists: bool,
    http_proxy: Optional[str],
    verify_md5: bool,
) -> bool:
    url = (
        f"{endpoint}/{exchange}/{data_type}/{date.strftime('%Y/%m/%d')}/"
        f"{urllib.parse.quote(symbol, safe='')}.{format}.gz"
    )
    download_path = os.path.join(download_dir, get_filename(exchange, data_type, date, symbol, format))

    if skip_if_exists and os.path.exists(download_path):
        return False

    await download_dataset_file(
        session=session,
        storage_session=storage_session,
        url=url,
        dest_path=download_path,
        request_slots=request_slots,
        http_proxy=http_proxy,
        verify_md5=verify_md5,
    )
    return True


def _parse_date(name: str, value: str) -> datetime:
    try:
        return dateutil.parser.isoparse(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"Invalid '{name}' argument: {value}. Please provide valid ISO date string. "
            "https://docs.python.org/3/library/datetime.html#datetime.date.fromisoformat"
        ) from exc
