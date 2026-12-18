"""Read-only Polymarket US REST feed; never submits exchange orders."""
from __future__ import annotations

import asyncio
import logging
from decimal import Decimal, InvalidOperation
from urllib.parse import quote

import httpx

from oracle3.data.data_source import DataSource
from oracle3.events.events import Event, OrderBookEvent
from oracle3.ticker.ticker import PolymarketUSTicker

logger = logging.getLogger(__name__)
PUBLIC_BASE = 'https://gateway.polymarket.us'


async def list_markets(client: httpx.AsyncClient, limit: int = 20) -> list[dict]:
    response = await client.get(
        PUBLIC_BASE + '/v1/markets',
        params={'active': 'true', 'closed': 'false', 'limit': limit},
    )
    response.raise_for_status()
    return response.json()['markets']


async def market_book(client: httpx.AsyncClient, slug: str) -> dict:
    response = await client.get(
        PUBLIC_BASE + '/v1/markets/' + quote(slug, safe='') + '/book'
    )
    response.raise_for_status()
    book = response.json()['marketData']
    if book.get('marketSlug') != slug:
        raise ValueError('Market slug mismatch')
    return book


def book_levels(book: dict) -> dict[tuple[str, Decimal], Decimal]:
    """Normalize posted USD prices and sizes without inventing liquidity."""
    levels = {}
    if book.get('state') != 'MARKET_STATE_OPEN':
        return levels
    for side, key in [('bid', 'bids'), ('ask', 'offers')]:
        for level in book.get(key, []):
            try:
                if level['px']['currency'] != 'USD':
                    continue
                price = Decimal(str(level['px']['value']))
                size = Decimal(str(level['qty']))
                if price.is_finite() and size.is_finite() and 0 < price < 1 and size > 0:
                    levels[(side, price)] = size
            except (KeyError, TypeError, InvalidOperation):
                continue
    return levels


class LivePolymarketUSDataSource(DataSource):
    """Poll a bounded set of public books, preserving level removals."""

    def __init__(self, limit: int = 20, polling_interval: float = 30.0):
        self.limit = limit
        self.polling_interval = polling_interval
        self.queue: asyncio.Queue[Event] = asyncio.Queue(maxsize=10000)
        self._task: asyncio.Task | None = None
        self._books: dict[PolymarketUSTicker, dict[tuple[str, Decimal], Decimal]] = {}
        self._tickers: dict[str, PolymarketUSTicker] = {}

    async def _update(self, ticker: PolymarketUSTicker, levels: dict) -> None:
        previous = self._books.get(ticker, {})
        for side, price in sorted(previous.keys() | levels.keys()):
            old = previous.get((side, price), Decimal(0))
            new = levels.get((side, price), Decimal(0))
            if old != new:
                await self.queue.put(OrderBookEvent(
                    ticker=ticker, price=price, size=new, size_delta=new-old, side=side
                ))
        self._books[ticker] = levels

    async def poll_once(self, client: httpx.AsyncClient) -> None:
        markets = await list_markets(client, self.limit)
        seen = set()
        for market in markets[:self.limit]:
            slug = market.get('slug')
            if not slug or not market.get('active') or market.get('closed'):
                continue
            seen.add(slug)
            ticker = self._tickers.setdefault(slug, PolymarketUSTicker(
                symbol=slug, name=market.get('description') or market.get('question') or slug
            ))
            try:
                levels = book_levels(await market_book(client, slug))
            except (httpx.HTTPError, KeyError, ValueError):
                logger.warning('Polymarket US book unavailable: %s', slug)
                levels = {}  # fail closed; remove stale quotes
            await self._update(ticker, levels)
        for ticker in list(self._books):
            if ticker.symbol not in seen:
                await self._update(ticker, {})
                self._books.pop(ticker, None)
                self._tickers.pop(ticker.symbol, None)

    async def _poll(self) -> None:
        async with httpx.AsyncClient(timeout=15) as client:
            while True:
                try:
                    await self.poll_once(client)
                except (httpx.HTTPError, KeyError, ValueError):
                    logger.warning('Polymarket US market discovery failed; clearing stale quotes')
                    for ticker in list(self._books):
                        await self._update(ticker, {})
                await asyncio.sleep(self.polling_interval)

    async def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._poll())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def get_next_event(self) -> Event | None:
        try:
            return await asyncio.wait_for(self.queue.get(), timeout=1)
        except asyncio.TimeoutError:
            return None
