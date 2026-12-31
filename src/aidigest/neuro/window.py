"""Check actual runner time before requesting the deployment environment."""

from datetime import datetime, time, timezone

# 08:45–09:58 Moscow. Leave time to deliver before the 10:00 digest.
START = time(5, 45)
STOP = time(6, 58)


def due(now: datetime) -> bool:
    return START <= now.astimezone(timezone.utc).time() < STOP


if __name__ == "__main__":
    print("due=" + str(due(datetime.now(timezone.utc))).lower())
