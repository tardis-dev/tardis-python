import asyncio
import gzip
import importlib
import json
import urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import zstandard
from aiohttp import web
from aiohttp.test_utils import TestServer

from tardis_dev import Channel, replay
from tardis_dev.replay import CachedSlice, _fetch_data_to_replay

replay_module = importlib.import_module("tardis_dev.replay")

LIVE_REPLAY_EXCHANGE = "bitmex"
LIVE_REPLAY_FROM = "2019-05-01T00:00:00.000Z"
LIVE_REPLAY_TO = "2019-05-01T00:01:00.000Z"
LIVE_MULTI_SLICE_REPLAY_TO = "2019-05-01T00:12:00.000Z"
LIVE_EMPTY_REPLAY_EXCHANGE = "binance"
LIVE_EMPTY_REPLAY_FROM = "2019-06-01T00:00:00.000Z"
LIVE_EMPTY_REPLAY_TO = "2019-06-01T00:01:00.000Z"


def _live_replay_filters():
    return [Channel("trade", ["BTCUSD"])]


def _live_empty_replay_filters():
    return [Channel("trade", ["batpax"])]


def _live_multi_slice_replay_filters():
    return [Channel("trade", ["ETHUSD"])]


class _FakeSession:
    async def __aenter__(self):
        return object()

    async def __aexit__(self, exc_type, exc, tb):
        return False


def _cache_slice(cached_slices, slice_date: datetime, path: Path, slice_size: int = 1):
    cached_slices[slice_date] = CachedSlice(str(path), slice_size)


@pytest.mark.live
@pytest.mark.asyncio
async def test_replay_live_data_yields_messages(tmp_path: Path):
    cache_dir = tmp_path / "cache"
    results = []
    async for item in replay(
        exchange=LIVE_REPLAY_EXCHANGE,
        from_date=LIVE_REPLAY_FROM,
        to_date=LIVE_REPLAY_TO,
        filters=_live_replay_filters(),
        cache_dir=str(cache_dir),
    ):
        results.append(item)
        if len(results) >= 1:
            break

    assert len(results) == 1
    assert all(item is not None for item in results)
    assert all(item.local_timestamp.year == 2019 for item in results)
    assert results[0].message["table"] == "trade"
    assert results[0].message["action"] == "partial"
    assert isinstance(results[0].message["data"], list)
    assert len(results[0].message["data"]) > 0


@pytest.mark.live
@pytest.mark.asyncio
async def test_replay_auto_cleanup_removes_live_processed_slices(tmp_path: Path):
    cache_dir = tmp_path / "cache"
    filters = _live_replay_filters()
    results = []
    async for item in replay(
        exchange=LIVE_REPLAY_EXCHANGE,
        from_date=LIVE_REPLAY_FROM,
        to_date=LIVE_REPLAY_TO,
        filters=filters,
        cache_dir=str(cache_dir),
        auto_cleanup=True,
    ):
        results.append(item)

    assert len(results) > 0
    assert list(cache_dir.iterdir()) == []


@pytest.mark.live
@pytest.mark.asyncio
async def test_replay_live_empty_slice_yields_no_messages(tmp_path: Path):
    cache_dir = tmp_path / "cache"
    results = []
    async for item in replay(
        exchange=LIVE_EMPTY_REPLAY_EXCHANGE,
        from_date=LIVE_EMPTY_REPLAY_FROM,
        to_date=LIVE_EMPTY_REPLAY_TO,
        filters=_live_empty_replay_filters(),
        cache_dir=str(cache_dir),
    ):
        results.append(item)

    assert results == []


@pytest.mark.live
@pytest.mark.asyncio
async def test_replay_live_data_reuses_multi_minute_slice_cache(tmp_path: Path):
    cache_dir = tmp_path / "cache"
    filters = _live_multi_slice_replay_filters()

    first_results = []
    async for item in replay(
        exchange=LIVE_REPLAY_EXCHANGE,
        from_date=LIVE_REPLAY_FROM,
        to_date=LIVE_MULTI_SLICE_REPLAY_TO,
        filters=filters,
        cache_dir=str(cache_dir),
        decode_response=False,
    ):
        first_results.append(item)

    multi_slice_paths = sorted(cache_dir.glob("feeds/**/*.size-*.json.*"))
    cached_paths = sorted(path.relative_to(cache_dir) for path in cache_dir.glob("feeds/**/*.json.*"))

    second_results = []
    async for item in replay(
        exchange=LIVE_REPLAY_EXCHANGE,
        from_date=LIVE_REPLAY_FROM,
        to_date=LIVE_MULTI_SLICE_REPLAY_TO,
        filters=filters,
        cache_dir=str(cache_dir),
        decode_response=False,
    ):
        second_results.append(item)

    assert len(first_results) > 0
    assert len(second_results) == len(first_results)
    assert len(multi_slice_paths) > 0
    assert sorted(path.relative_to(cache_dir) for path in cache_dir.glob("feeds/**/*.json.*")) == cached_paths


def test_replay_rejects_invalid_date_order():
    async def collect():
        async for _ in replay(exchange="bitmex", from_date="2019-06-02", to_date="2019-06-01"):
            pass

    with pytest.raises(ValueError):
        asyncio.run(collect())


def test_replay_rejects_invalid_filter_items():
    async def collect():
        async for _ in replay(exchange="bitmex", from_date="2019-06-01", to_date="2019-06-02", filters=["bad"]):
            pass

    with pytest.raises(ValueError, match="filters"):
        asyncio.run(collect())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("from_date", "to_date"),
    [
        (datetime(2019, 5, 1, 0, 0), datetime(2019, 5, 1, 0, 1)),
        (
            datetime(2019, 5, 1, 2, 0, tzinfo=timezone(timedelta(hours=2))),
            datetime(2019, 5, 1, 2, 1, tzinfo=timezone(timedelta(hours=2))),
        ),
    ],
    ids=["naive-utc", "timezone-aware-to-utc"],
)
async def test_replay_normalizes_datetime_inputs_to_utc_query(tmp_path: Path, from_date: datetime, to_date: datetime):
    queries = []

    async def handle(request):
        queries.append(dict(request.query))
        body = gzip.compress(b'2019-05-01T00:00:00.0000000Z {"table":"trade"}\n')
        return web.Response(
            body=body,
            headers={"Content-Encoding": "gzip", "X-Slice-Size": "1", "X-Suggested-Slice-Size": "1"},
        )

    app = web.Application()
    app.router.add_get("/data-feeds/bitmex", handle)
    async with TestServer(app) as server:
        results = [
            item
            async for item in replay(
                exchange=LIVE_REPLAY_EXCHANGE,
                from_date=from_date,
                to_date=to_date,
                filters=[
                    Channel("trade", ["ETHUSD", "BTCUSD"]),
                    Channel("trade", ["BTCUSD"]),
                    Channel("book"),
                ],
                endpoint=str(server.make_url("/")).rstrip("/"),
                cache_dir=str(tmp_path),
                compression="gzip",
            )
        ]

    assert len(results) == 1
    assert [(query["from"], query["offset"]) for query in queries] == [("2019-05-01T00:00:00.000Z", "0")]
    assert json.loads(queries[0]["filters"]) == [
        {"channel": "book", "symbols": None},
        {"channel": "trade", "symbols": ["BTCUSD", "ETHUSD"]},
    ]


@pytest.mark.asyncio
async def test_replay_raw_mode_returns_bytes(monkeypatch, tmp_path: Path):
    filters = _live_replay_filters()
    slice_path = tmp_path / "slice.json.gz"

    with gzip.open(slice_path, "wb") as file:
        file.write(b'2019-05-01T00:00:00.0000000Z {"table":"trade","action":"partial","data":[{"symbol":"BTCUSD"}]}\n')

    async def fake_fetch_data_to_replay(**kwargs):
        _cache_slice(kwargs["cached_slices"], datetime(2019, 5, 1, 0, 0, tzinfo=timezone.utc), slice_path)
        return None

    monkeypatch.setattr(replay_module, "_fetch_data_to_replay", fake_fetch_data_to_replay)

    results = []
    async for item in replay(
        exchange=LIVE_REPLAY_EXCHANGE,
        from_date=LIVE_REPLAY_FROM,
        to_date=LIVE_REPLAY_TO,
        filters=filters,
        cache_dir=str(tmp_path),
        decode_response=False,
    ):
        results.append(item)

    assert len(results) == 1
    assert results[0] is not None
    assert isinstance(results[0].local_timestamp, bytes)
    assert isinstance(results[0].message, bytes)
    assert results[0].local_timestamp == b"2019-05-01T00:00:00.0000000Z"
    assert results[0].message == b'{"table":"trade","action":"partial","data":[{"symbol":"BTCUSD"}]}\n'


@pytest.mark.asyncio
@pytest.mark.parametrize("compression", ["zstd", "gzip"])
async def test_replay_negotiates_compression_using_accept_encoding(tmp_path: Path, compression):
    requests = []

    async def handle(request):
        requests.append((dict(request.query), request.headers.get("Accept-Encoding")))
        offset = int(request.query["offset"])
        slice_size = int(request.query.get("sliceSize", 1))
        minutes = [
            f'2019-05-01T00:0{minute}:00.0000000Z {{"sequence":{minute}}}\n'.encode()
            for minute in range(offset, offset + slice_size)
        ]
        body = (
            gzip.compress(b"".join(minutes))
            if compression == "gzip"
            else b"".join(zstandard.ZstdCompressor().compress(minute) for minute in minutes)
        )
        return web.Response(
            body=body,
            headers={"Content-Encoding": compression, "X-Slice-Size": str(slice_size), "X-Suggested-Slice-Size": "2"},
        )

    app = web.Application()
    app.router.add_get("/data-feeds/bitmex", handle)
    async with TestServer(app) as server:
        for attempt in range(2):
            results = [
                item
                async for item in replay(
                    exchange="bitmex",
                    from_date=LIVE_REPLAY_FROM,
                    to_date="2019-05-01T00:04:00.000Z",
                    filters=_live_replay_filters(),
                    endpoint=str(server.make_url("/")).rstrip("/"),
                    cache_dir=str(tmp_path),
                    compression=compression,
                )
            ]
            assert [item.message["sequence"] for item in results if item is not None] == [0, 1, 2, 3]
            assert len(requests) == (3 if attempt == 0 else 5)

    assert sorted(query["offset"] for query, _ in requests[3:]) == ["0", "3"]
    assert any(query.get("sliceSize") == "2" for query, _ in requests)
    for query, encoding in requests:
        assert "compression" not in query
        assert encoding == ("gzip" if compression == "gzip" else "zstd, gzip")


@pytest.mark.asyncio
@pytest.mark.parametrize("first_status", [200, 400])
async def test_replay_overlaps_boundary_checks_without_yielding_before_last_passes(tmp_path: Path, first_status):
    first_arrived = asyncio.Event()
    last_arrived = asyncio.Event()

    async def handle(request):
        offset = request.query["offset"]
        if offset == "0":
            first_arrived.set()
            if first_status == 200:
                body = gzip.compress(b'2019-05-01T00:00:00.0000000Z {"sequence":0}\n')
                return web.Response(
                    body=body,
                    headers={"Content-Encoding": "gzip", "X-Slice-Size": "1", "X-Suggested-Slice-Size": "1"},
                )
            return web.Response(status=400, text="first denied")

        if offset == "2":
            last_arrived.set()
            # Wait for offset 0 so sequential boundary checks fail instead of passing silently.
            await asyncio.wait_for(first_arrived.wait(), timeout=2)
            if first_status == 200:
                await asyncio.sleep(0.2)
            return web.Response(status=401, text="last denied")

        raise AssertionError(f"unexpected offset {offset}")

    app = web.Application()
    app.router.add_get("/data-feeds/bitmex", handle)
    async with TestServer(app) as server:
        yielded = []

        async def run_replay():
            async for item in replay(
                exchange="bitmex",
                from_date=LIVE_REPLAY_FROM,
                to_date="2019-05-01T00:03:00.000Z",
                filters=_live_replay_filters(),
                endpoint=str(server.make_url("/")).rstrip("/"),
                cache_dir=str(tmp_path),
                compression="gzip",
            ):
                yielded.append(item)

        with pytest.raises(urllib.error.HTTPError) as exc_info:
            await asyncio.wait_for(run_replay(), timeout=5)

    assert last_arrived.is_set()
    assert first_arrived.is_set()
    assert yielded == []
    assert exc_info.value.code == 401
    assert exc_info.value.msg == "last denied"


@pytest.mark.asyncio
async def test_fetch_data_to_replay_cancels_first_slice_when_last_fails(monkeypatch):
    first_cancelled = asyncio.Event()

    async def fake_create_session(api_key: str, timeout: int, accept_encoding: str):
        return _FakeSession()

    async def fake_fetch_slice_if_not_cached(**kwargs):
        if kwargs["offset"] == 2:
            raise urllib.error.HTTPError("https://api.tardis.dev/v1/data-feeds/bitmex", 401, "last denied", {}, None)
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            first_cancelled.set()
            raise

    monkeypatch.setattr(replay_module, "create_session", fake_create_session)
    monkeypatch.setattr(replay_module, "_fetch_slice_if_not_cached", fake_fetch_slice_if_not_cached)

    with pytest.raises(urllib.error.HTTPError) as exc_info:
        await asyncio.wait_for(
            _fetch_data_to_replay(
                exchange="bitmex",
                from_date=datetime(2019, 6, 1, 0, 0),
                to_date=datetime(2019, 6, 1, 0, 3),
                filters=[Channel("trade", ["BTCUSD"])],
                endpoint="https://api.tardis.dev/v1",
                cache_dir="/tmp/cache",
                api_key="",
                timeout=60,
                http_proxy=None,
                filters_hash="hash",
            ),
            timeout=2,
        )

    assert exc_info.value.code == 401
    assert first_cancelled.is_set()


@pytest.mark.asyncio
async def test_replay_raises_when_fetch_finishes_without_expected_slice(monkeypatch, tmp_path: Path):
    async def fake_fetch_data_to_replay(**kwargs):
        return None

    monkeypatch.setattr(replay_module, "_fetch_data_to_replay", fake_fetch_data_to_replay)

    async def consume():
        async for _ in replay(
            exchange=LIVE_REPLAY_EXCHANGE,
            from_date=LIVE_REPLAY_FROM,
            to_date=LIVE_REPLAY_TO,
            filters=_live_replay_filters(),
            cache_dir=str(tmp_path),
        ):
            pass

    with pytest.raises(RuntimeError, match="without slice"):
        await asyncio.wait_for(consume(), timeout=1)


@pytest.mark.asyncio
async def test_replay_wakes_consumer_for_interior_slice_before_fetch_finishes(tmp_path: Path):
    yielded_minute_one = asyncio.Event()

    async def handle(request):
        offset = int(request.query["offset"])
        if offset == 2:
            # Hold slice 2 until the consumer has already woken up and yielded interior slice 1.
            await asyncio.wait_for(yielded_minute_one.wait(), timeout=2)
        body = gzip.compress(f'2019-05-01T00:0{offset}:00.0000000Z {{"sequence":{offset}}}\n'.encode())
        return web.Response(
            body=body,
            headers={"Content-Encoding": "gzip", "X-Slice-Size": "1", "X-Suggested-Slice-Size": "1"},
        )

    app = web.Application()
    app.router.add_get("/data-feeds/bitmex", handle)
    sequences = []
    async with TestServer(app) as server:

        async def run_replay():
            async for item in replay(
                exchange="bitmex",
                from_date=LIVE_REPLAY_FROM,
                to_date="2019-05-01T00:04:00.000Z",
                filters=_live_replay_filters(),
                endpoint=str(server.make_url("/")).rstrip("/"),
                cache_dir=str(tmp_path),
                compression="gzip",
            ):
                sequences.append(item.message["sequence"])
                if item.message["sequence"] == 1:
                    yielded_minute_one.set()

        await asyncio.wait_for(run_replay(), timeout=5)

    assert sequences == [0, 1, 2, 3]


@pytest.mark.asyncio
async def test_replay_returns_disconnect_markers_only_when_requested(monkeypatch, tmp_path: Path):
    slice_path = tmp_path / "slice.json.gz"
    scoped = {"tardisType": "disconnect", "scope": [{"channels": ["trade"], "symbols": ["BTCUSD"]}]}
    bare = {"tardisType": "disconnect"}
    trade = {"table": "trade", "data": [{"symbol": "BTCUSD"}]}
    with gzip.open(slice_path, "wt") as file:
        for message in (None, None, scoped, None, trade, bare):
            file.write(f"2019-05-01T00:00:00.0000000Z {json.dumps(message, separators=(',', ':'))}\n" if message else "\n")

    async def fake_fetch_data_to_replay(**kwargs):
        _cache_slice(kwargs["cached_slices"], datetime(2019, 5, 1, 0, 0, tzinfo=timezone.utc), slice_path)

    monkeypatch.setattr(replay_module, "_fetch_data_to_replay", fake_fetch_data_to_replay)

    async def messages(**options):
        replayed = replay(LIVE_REPLAY_EXCHANGE, LIVE_REPLAY_FROM, LIVE_REPLAY_TO, **options)
        return [response and response.message async for response in replayed]

    assert await messages() == [trade]
    assert await messages(with_disconnects=True) == [None, scoped, None, trade, bare]
