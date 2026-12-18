import base64
from decimal import Decimal

import httpx
import pytest
from click.testing import CliRunner
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from oracle3.cli.cli import cli
from oracle3.cli.polymarket_us import account_headers
from oracle3.data.live.polymarket_us_data_source import LivePolymarketUSDataSource, book_levels


def test_account_signing_is_get_only():
    secret = bytes(range(32))
    path = '/v1/account/balances'
    headers = account_headers(path, 'test-key', base64.b64encode(secret).decode())
    message = f"{headers['X-PM-Timestamp']}GET{path}".encode()
    Ed25519PrivateKey.from_private_bytes(secret).public_key().verify(
        base64.b64decode(headers['X-PM-Signature']), message
    )
    with pytest.raises(ValueError):
        account_headers('/v1/orders', 'test-key', base64.b64encode(secret).decode())


@pytest.mark.asyncio
async def test_public_books_and_removed_levels():
    price = '0.40'
    def handler(request):
        assert request.method == 'GET'
        assert request.url.host == 'gateway.polymarket.us'
        assert 'X-PM-Access-Key' not in request.headers
        if request.url.path == '/v1/markets':
            return httpx.Response(200, json={'markets': [
                {'slug': 'test-market', 'question': 'Synthetic test', 'active': True, 'closed': False}
            ]})
        return httpx.Response(200, json={'marketData': {
            'marketSlug': 'test-market', 'state': 'MARKET_STATE_OPEN',
            'bids': [{'px': {'value': price, 'currency': 'USD'}, 'qty': '3'}],
            'offers': [{'px': {'value': '0.60', 'currency': 'USD'}, 'qty': '2'}],
        }})
    feed = LivePolymarketUSDataSource()
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        await feed.poll_once(client)
        first = [await feed.queue.get(), await feed.queue.get()]
        assert {e.price for e in first} == {Decimal('0.4'), Decimal('0.6')}
        price = '0.45'
        await feed.poll_once(client)
        changed = [await feed.queue.get(), await feed.queue.get()]
        assert {e.price: e.size for e in changed} == {Decimal('0.4'): Decimal(0), Decimal('0.45'): Decimal(3)}
        assert feed.queue.empty()


def test_closed_book_has_no_levels():
    assert book_levels({'state': 'MARKET_STATE_CLOSED', 'bids': [{'px': {'value': '0.5', 'currency': 'USD'}, 'qty': '1'}]}) == {}


def test_us_is_not_a_live_execution_choice():
    runner = CliRunner()
    assert 'polymarket-us' in runner.invoke(cli, ['dashboard', '--help']).output
    assert 'polymarket-us' not in runner.invoke(cli, ['live', 'run', '--help']).output
