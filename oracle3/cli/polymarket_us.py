"""Public market discovery and authenticated, GET-only account inspection."""

import asyncio
import base64
import json
import os
import time

import click
import httpx
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from oracle3.data.live.polymarket_us_data_source import list_markets

ACCOUNT_BASE = 'https://api.polymarket.us'
ACCOUNT_PATHS = {'/v1/account/balances', '/v1/portfolio/positions'}


def account_headers(path: str, key_id: str, secret: str) -> dict[str, str]:
    if path not in ACCOUNT_PATHS:
        raise ValueError('Only account balance and position reads are allowed')
    private = Ed25519PrivateKey.from_private_bytes(base64.b64decode(secret, validate=True)[:32])
    timestamp = str(int(time.time() * 1000))
    signature = private.sign(f'{timestamp}GET{path}'.encode())
    return {
        'X-PM-Access-Key': key_id,
        'X-PM-Timestamp': timestamp,
        'X-PM-Signature': base64.b64encode(signature).decode(),
    }


@click.group(name='polymarket-us')
def polymarket_us():
    """Read Polymarket US public data and account information. No order submission."""


@polymarket_us.command()
@click.option('--limit', default=5, type=click.IntRange(1, 100))
def markets(limit: int):
    """List public market data without credentials."""
    async def run():
        async with httpx.AsyncClient(timeout=15) as client:
            return await list_markets(client, limit)

    try:
        result = asyncio.run(run())
    except (httpx.HTTPError, KeyError, ValueError) as exc:
        raise click.ClickException(f'Market request failed: {type(exc).__name__}') from exc
    click.echo(json.dumps(result, indent=2))


@polymarket_us.command()
def account():
    """Read balances and positions only; credentials stay local."""
    key_id = os.getenv('POLYMARKET_US_KEY_ID') or click.prompt('API key ID', hide_input=True)
    secret = os.getenv('POLYMARKET_US_SECRET_KEY') or click.prompt('Secret key', hide_input=True)
    result = {}
    try:
        with httpx.Client(timeout=15, follow_redirects=False) as client:
            for label, path in [('balances', '/v1/account/balances'), ('positions', '/v1/portfolio/positions')]:
                response = client.get(ACCOUNT_BASE + path, headers=account_headers(path, key_id, secret))
                response.raise_for_status()
                result[label] = response.json()
    except httpx.HTTPStatusError as exc:
        raise click.ClickException(f'Account request failed: HTTP {exc.response.status_code}') from exc
    except (ValueError, httpx.HTTPError) as exc:
        raise click.ClickException(f'Account request failed: {type(exc).__name__}') from exc
    click.echo(json.dumps(result, indent=2))
