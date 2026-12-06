from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
import uuid

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    from src.logger import get_extract_logger
except ModuleNotFoundError:
    from logger import get_extract_logger

try:
    from src.settings import (
        APPEND_PARAMS,
        DATA_DIR,
        DEFAULT_DISCOVER_PAGES,
        ENDPOINTS,
        REQUEST_DELAY,
        REQUEST_TIMEOUT,
        RETRY_BACKOFF_FACTOR,
        RETRY_STATUS_FORCELIST,
        RETRY_TOTAL,
        TMDB_BASE_URL,
        TOP_CAST_LIMIT,
    )
except ModuleNotFoundError:
    from settings import (
        APPEND_PARAMS,
        DATA_DIR,
        DEFAULT_DISCOVER_PAGES,
        ENDPOINTS,
        REQUEST_DELAY,
        REQUEST_TIMEOUT,
        RETRY_BACKOFF_FACTOR,
        RETRY_STATUS_FORCELIST,
        RETRY_TOTAL,
        TMDB_BASE_URL,
        TOP_CAST_LIMIT,
    )

logger = get_extract_logger()

PARQUET_COLUMNS = ["extract_id", "extracted_at", "payload"]


def generate_run_id():
    return f"run_{uuid.uuid4().hex[:8]}"


def create_session():
    token = os.getenv("ACCESS_TOKEN") or os.getenv("TMDB_ACCESS_TOKEN")
    if not token:
        raise ValueError("Chưa cấu hình ACCESS_TOKEN trong file .env")

    session = requests.Session()
    session.headers.update(
        {
            "accept": "application/json",
            "Authorization": f"Bearer {token}",
        }
    )

    retry = Retry(
        total=RETRY_TOTAL,
        backoff_factor=RETRY_BACKOFF_FACTOR,
        status_forcelist=RETRY_STATUS_FORCELIST,
        allowed_methods=["GET"],
        respect_retry_after_header=True,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    return session


def fetch_json(
    session,
    endpoint,
    params=None,
    delay=REQUEST_DELAY,
):
    url = f"{TMDB_BASE_URL}{endpoint}"
    try:
        res = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
        if res.status_code == 404:
            logger.warning("Không tìm thấy (404): %s", endpoint)
            return None
        res.raise_for_status()
        if delay > 0:
            time.sleep(delay)
        return res.json()
    except requests.RequestException as exc:
        logger.error("Lỗi khi gọi %s: %s", endpoint, exc)
        return None


def write_parquet(records, filepath, extract_id):
    target_path = Path(filepath)
    target_path.parent.mkdir(parents=True, exist_ok=True)

    rows = [
        {
            "extract_id": extract_id,
            "extracted_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "payload": json.dumps(record, ensure_ascii=False),
        }
        for record in records
    ]

    df = pd.DataFrame(rows, columns=PARQUET_COLUMNS).astype("string")
    df.to_parquet(target_path, engine="pyarrow", index=False)

    count = len(rows)
    logger.info("Đã ghi %d dòng vào %s", count, target_path)
    return count


def extract_movie_genres(session):
    data = fetch_json(session, ENDPOINTS["movie_genres"])
    if not data:
        return []
    return data.get("genres") or []


def discover_ids(
    session,
    media_type,
    pages=DEFAULT_DISCOVER_PAGES,
):
    endpoint = ENDPOINTS[f"discover_{media_type}"]
    ids = []
    seen = set()

    for page in range(1, pages + 1):
        data = fetch_json(
            session,
            endpoint,
            params={"page": page, "sort_by": "popularity.desc"},
        )
        if not data:
            break
        for item in data.get("results") or []:
            item_id = item.get("id")
            if item_id is not None and item_id not in seen:
                seen.add(item_id)
                ids.append(item_id)

    return ids


def extract_movies(
    session,
    movie_ids,
    collected_person_ids,
):
    params = {"append_to_response": APPEND_PARAMS["movie"]}
    for movie_id in movie_ids:
        endpoint = ENDPOINTS["movie_detail"].format(movie_id=movie_id)
        data = fetch_json(session, endpoint, params=params)
        if not data:
            continue

        credits_data = data.get("credits") or {}
        for cast in (credits_data.get("cast") or [])[:TOP_CAST_LIMIT]:
            person_id = cast.get("id")
            if person_id is not None:
                collected_person_ids.add(person_id)

        yield data


def extract_tv_and_seasons(
    session,
    tv_ids,
    collected_person_ids,
):
    params = {"append_to_response": APPEND_PARAMS["tv"]}
    tv_records = []
    season_records = []

    for tv_id in tv_ids:
        tv_endpoint = ENDPOINTS["tv_detail"].format(tv_id=tv_id)
        tv_data = fetch_json(session, tv_endpoint, params=params)
        if not tv_data:
            continue

        credits_data = tv_data.get("credits") or {}
        for cast in (credits_data.get("cast") or [])[:TOP_CAST_LIMIT]:
            person_id = cast.get("id")
            if person_id is not None:
                collected_person_ids.add(person_id)

        tv_records.append(tv_data)

        for season in tv_data.get("seasons") or []:
            season_num = season.get("season_number")
            if season_num is None or season_num == 0:
                continue

            season_endpoint = ENDPOINTS["tv_season"].format(
                tv_id=tv_id,
                season_number=season_num,
            )
            season_data = fetch_json(session, season_endpoint)
            if season_data:
                season_data["tv_id"] = tv_id
                season_records.append(season_data)

    return tv_records, season_records


def extract_people(session, person_ids):
    params = {"append_to_response": APPEND_PARAMS["person"]}
    for person_id in sorted(person_ids):
        endpoint = ENDPOINTS["person_detail"].format(person_id=person_id)
        data = fetch_json(session, endpoint, params=params)
        if data:
            yield data


def run_extract(
    movie_pages=DEFAULT_DISCOVER_PAGES,
    tv_pages=DEFAULT_DISCOVER_PAGES,
    data_dir=DATA_DIR,
):
    run_id = generate_run_id()
    utc_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    output_dir = Path(data_dir) / utc_date / run_id

    logger.info(
        "Bắt đầu extract | run_id=%s | output_dir=%s | movie_pages=%d | tv_pages=%d",
        run_id,
        output_dir,
        movie_pages,
        tv_pages,
    )

    collected_person_ids = set()

    with create_session() as session:
        genres = extract_movie_genres(session)
        genre_count = write_parquet(
            genres,
            output_dir / "movie_genres.parquet",
            run_id,
        )

        movie_ids = discover_ids(session, "movie", pages=movie_pages)
        logger.info("Tìm thấy %d movie_ids từ %d trang discover", len(movie_ids), movie_pages)
        movie_count = write_parquet(
            extract_movies(session, movie_ids, collected_person_ids),
            output_dir / "movies.parquet",
            run_id,
        )

        tv_ids = discover_ids(session, "tv", pages=tv_pages)
        logger.info("Tìm thấy %d tv_ids từ %d trang discover", len(tv_ids), tv_pages)
        tv_records, season_records = extract_tv_and_seasons(
            session,
            tv_ids,
            collected_person_ids,
        )
        tv_count = write_parquet(
            tv_records,
            output_dir / "tv.parquet",
            run_id,
        )
        season_count = write_parquet(
            season_records,
            output_dir / "tv_seasons.parquet",
            run_id,
        )

        logger.info("Thu thập được %d person_ids duy nhất", len(collected_person_ids))
        people_count = write_parquet(
            extract_people(session, collected_person_ids),
            output_dir / "people.parquet",
            run_id,
        )

    logger.info(
        "Hoàn tất extract | run_id=%s | movie_genres=%d | movies=%d | tv=%d | tv_seasons=%d | people=%d | output_dir=%s",
        run_id,
        genre_count,
        movie_count,
        tv_count,
        season_count,
        people_count,
        output_dir,
    )
    return output_dir


if __name__ == "__main__":
    run_extract()
