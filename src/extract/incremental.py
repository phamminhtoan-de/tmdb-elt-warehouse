from datetime import date, datetime, timedelta, timezone


def utc_today():
    return datetime.now(timezone.utc).date()


def parse_utc_date(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).date()
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        return datetime.strptime(text, "%Y-%m-%d").date()
    raise ValueError(f"Ngày UTC không hợp lệ: {value!r}")


def compute_date_window(
    mode,
    last_synced_date,
    incremental_cfg,
    start_date_override=None,
    end_date_override=None,
    today_utc=None,
):
    end_date = parse_utc_date(end_date_override) or parse_utc_date(today_utc) or utc_today()
    explicit_start = parse_utc_date(start_date_override)

    if explicit_start is not None:
        if explicit_start > end_date:
            raise ValueError(
                f"start_date ({explicit_start}) không được lớn hơn end_date ({end_date})"
            )
        return explicit_start, end_date

    if mode == "full" or last_synced_date is None:
        backfill_days = int(incremental_cfg.get("initial_backfill_days", 1))
        start_date = end_date - timedelta(days=backfill_days - 1)
    else:
        lookback_days = int(incremental_cfg.get("lookback_days", 1))
        synced = parse_utc_date(last_synced_date)
        start_date = synced - timedelta(days=lookback_days)
        if start_date > end_date:
            start_date = end_date

    return start_date, end_date


def split_date_chunks(start_date, end_date, max_chunk_days=14):
    start = parse_utc_date(start_date)
    end = parse_utc_date(end_date)
    if start is None or end is None or start > end:
        raise ValueError(f"Khoảng ngày không hợp lệ: {start}..{end}")
    if isinstance(max_chunk_days, bool) or not isinstance(max_chunk_days, int) or max_chunk_days < 1 or max_chunk_days > 14:
        raise ValueError(f"max_chunk_days phải trong khoảng 1..14, nhận {max_chunk_days!r}")

    chunks = []
    cur = start
    while cur <= end:
        chunk_end = min(end, cur + timedelta(days=max_chunk_days - 1))
        chunks.append((cur, chunk_end))
        cur = chunk_end + timedelta(days=1)
    return chunks
