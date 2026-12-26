"""Poll the Ohme API and send an ntfy push when a charge session starts or ends.

Runs once per invocation (GitHub Actions calls it on a schedule).
State from the previous run is kept in state.json, restored by actions/cache.

Environment variables (set as GitHub secrets):
  OHME_EMAIL, OHME_PASSWORD  - the same login you use in the Ohme app
  NTFY_TOPIC                 - a hard-to-guess topic name for ntfy.sh
"""

import asyncio
import json
import logging
import os
from pathlib import Path

import aiohttp
from ohme import ChargerStatus, OhmeApiClient

STATE_FILE = Path("state.json")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def read_previous_state() -> str | None:
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text()).get("charging")
    return None


def write_state(charging: bool) -> None:
    STATE_FILE.write_text(json.dumps({"charging": charging}))


def is_charging(client: OhmeApiClient) -> bool:
    return client.status is ChargerStatus.CHARGING


async def notify(session: aiohttp.ClientSession, topic: str, message: str) -> None:
    logger.info("Sending ntfy notification")
    async with session.post(
        f"https://ntfy.sh/{topic}",
        data=message.encode("utf-8"),
        headers={"Title": "Ohme charger"},
    ) as resp:
        resp.raise_for_status()
        logger.info("ntfy notification accepted (HTTP %s)", resp.status)


async def main() -> None:
    logger.info("Starting Ohme charger check")
    async with aiohttp.ClientSession() as http:
        client = OhmeApiClient(
            os.environ["OHME_EMAIL"],
            os.environ["OHME_PASSWORD"],
            http,
        )
        logger.debug("Authenticating with Ohme")
        await client.async_login()
        logger.debug("Fetching charger details")
        await client.async_update_device_info()
        logger.debug("Fetching current charge session")
        await client.async_get_charge_session()

        now = is_charging(client)
        topic = os.environ["NTFY_TOPIC"]
        logger.info("Current charger status: %s", client.status.value)

        before = read_previous_state()

        if before is None:
            # First run: record state without notifying.
            logger.info("First run; recording charging=%s without notification", now)
        elif now and not before:
            logger.info("Charging started")
            await notify(http, topic, "Charging has started.")
        elif before and not now:
            logger.info("Charging finished")
            await notify(http, topic, "Charging has finished.")

        write_state(now)
        logger.info("Saved charging state: %s", now)


if __name__ == "__main__":
    asyncio.run(main())
