"""Poll the Ohme API and send an ntfy push when a charge session starts or ends.

Each GitHub Actions run loops for RUN_MINUTES, polling every POLL_INTERVAL_SECONDS.
State is kept in state.json between polls, and between runs via actions/cache.

Notifications:
  - One push when charging starts, one when it finishes.
  - Failed polls are logged, not notified, so nothing spams your phone or
    GitHub's failure emails. The job always exits 0.
  - One warning push if polls have failed for FAILURE_ALERT_AFTER_MINUTES in a
    row, so you know if the integration has stopped working.

Environment variables (set as GitHub secrets / env):
  OHME_EMAIL, OHME_PASSWORD  - the same login you use in the Ohme app
  NTFY_TOPIC                 - a hard-to-guess topic name for ntfy.sh
  RUN_MINUTES                - optional, how long to loop (default 55)
"""

import asyncio
import json
import logging
import os
import time
from pathlib import Path

import aiohttp
from ohme import ChargerStatus, OhmeApiClient

STATE_FILE = Path("state.json")
POLL_INTERVAL_SECONDS = 180  # every 3 minutes
FAILURE_ALERT_AFTER_MINUTES = 30
FAILURE_ALERT_AFTER_POLLS = FAILURE_ALERT_AFTER_MINUTES * 60 // POLL_INTERVAL_SECONDS

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def read_previous_state() -> bool | None:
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


async def check_charger(http: aiohttp.ClientSession) -> tuple[bool, str]:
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
    return is_charging(client), client.status.value


async def handle_state(http: aiohttp.ClientSession, topic: str, charging: bool) -> None:
    before = read_previous_state()

    if before is None:
        logger.info("First run; recording charging=%s without notification", charging)
    elif charging and not before:
        logger.info("Charging started")
        await notify(http, topic, "Charging has started.")
    elif before and not charging:
        logger.info("Charging finished")
        await notify(http, topic, "Charging has finished.")

    # Save state only after any notification has gone out, so a failed push
    # is retried on the next poll instead of being lost.
    write_state(charging)
    logger.info("Saved charging state: %s", charging)


async def run_loop(topic: str) -> None:
    run_seconds = int(os.environ.get("RUN_MINUTES", "55")) * 60
    deadline = time.monotonic() + run_seconds
    failures = 0
    warned = False

    async with aiohttp.ClientSession() as http:
        while time.monotonic() < deadline:
            try:
                charging, status = await check_charger(http)
                logger.info("Current charger status: %s", status)
                failures = 0
                warned = False
                await handle_state(http, topic, charging)
            except Exception as exc:  # keep polling; never fail the job
                failures += 1
                logger.warning("Poll failed (%d in a row): %r", failures, exc)
                if failures >= FAILURE_ALERT_AFTER_POLLS and not warned:
                    try:
                        await notify(
                            http,
                            topic,
                            f"Ohme checks have failed for {FAILURE_ALERT_AFTER_MINUTES} minutes in a row.",
                        )
                    except Exception as notify_exc:
                        logger.warning("Warning push failed: %r", notify_exc)
                    warned = True

            await asyncio.sleep(POLL_INTERVAL_SECONDS)


async def main() -> None:
    logger.info("Starting Ohme charger check loop")
    await run_loop(os.environ["NTFY_TOPIC"])


if __name__ == "__main__":
    asyncio.run(main())
