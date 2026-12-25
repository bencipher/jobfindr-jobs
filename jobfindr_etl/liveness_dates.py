"""UTC deadline used by ingestion and the public read model."""
from datetime import datetime, time, timezone


def deadline_utc(raw: str | None) -> datetime | None:
    if not raw:
        return None
    value = raw.strip()
    try:
        if len(value) == 10:
            return datetime.combine(datetime.fromisoformat(value).date(), time.max, timezone.utc)
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except (ValueError, OverflowError):
        return None
