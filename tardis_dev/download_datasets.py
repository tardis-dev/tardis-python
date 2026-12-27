import asyncio
import os
import re
import urllib.parse
from datetime import datetime, timedelta
from itertools import islice, product
from typing import Callable, Literal, Optional, Sequence

import dateutil.parser

from tardis_dev._http import create_session, download_dataset_file
from tardis_dev._options import DEFAULT_DATASETS_ENDPOINT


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

    # List every file once, with the last and the first day of each symbol and data type at the front.
    dates = [start_date + timedelta(days=offset) for offset in range(days_count_to_fetch)]
    dataset_symbols = dict.fromkeys(symbol.replace(":", "-").replace("/", "-").upper() for symbol in symbols)
    files = product(dataset_symbols, dict.fromkeys(data_types), dates[-1:] + dates[:-1])

    # One limit for all files and their ranges, so splitting files into ranges doesn't add connections.
    request_slots = asyncio.Semaphore(concurrency)
    # Storage redirects get their own session, so the API key is never sent to storage.
    async with await create_session(api_key, timeout) as session, await create_session("", timeout) as storage_session:

        async def download_files(files):
            for symbol, data_type, date in files:
                dest_path = os.path.join(download_dir, get_filename(exchange, data_type, date, symbol, format))
                if skip_if_exists and os.path.exists(dest_path):
                    continue

                url_symbol = urllib.parse.quote(symbol, safe="")
                await download_dataset_file(
                    session=session,
                    storage_session=storage_session,
                    url=f"{endpoint}/{exchange}/{data_type}/{date:%Y/%m/%d}/{url_symbol}.{format}.gz",
                    dest_path=dest_path,
                    request_slots=request_slots,
                    http_proxy=http_proxy,
                    verify_md5=verify_md5,
                )

        # Check access to both ends of the range before starting the rest.
        await download_files(islice(files, 2))

        # Every worker takes the next file from the same iterator.
        workers = [asyncio.create_task(download_files(files)) for _ in range(concurrency)]
        try:
            await asyncio.gather(*workers)
        except BaseException:
            for worker in workers:
                worker.cancel()

            await asyncio.gather(*workers, return_exceptions=True)
            raise


def _parse_date(name: str, value: str) -> datetime:
    try:
        return dateutil.parser.isoparse(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"Invalid '{name}' argument: {value}. Please provide valid ISO date string. "
            "https://docs.python.org/3/library/datetime.html#datetime.date.fromisoformat"
        ) from exc
