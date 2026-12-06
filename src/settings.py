import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
ENV_PATH = BASE_DIR / ".env"
LOG_DIR = BASE_DIR / "logs"
DATA_DIR = BASE_DIR / "data"

load_dotenv(ENV_PATH)

TMDB_BASE_URL = os.getenv("API_BASE_URL", "https://api.themoviedb.org/3").rstrip("/")
TMDB_ACCESS_TOKEN = os.getenv("ACCESS_TOKEN") or os.getenv("TMDB_ACCESS_TOKEN")
REQUEST_TIMEOUT = 15
REQUEST_DELAY = 0.05
RETRY_TOTAL = 5
RETRY_BACKOFF_FACTOR = 1.5
RETRY_STATUS_FORCELIST = [429, 500, 502, 503, 504]
DEFAULT_DISCOVER_PAGES = 1
TOP_CAST_LIMIT = 5

APPEND_PARAMS = {
    "movie": "credits,translations,reviews,watch/providers",
    "tv": "credits",
    "person": "combined_credits,images",
}

ENDPOINTS = {
    "movie_genres": "/genre/movie/list",
    "discover_movie": "/discover/movie",
    "discover_tv": "/discover/tv",
    "movie_detail": "/movie/{movie_id}",
    "tv_detail": "/tv/{tv_id}",
    "tv_season": "/tv/{tv_id}/season/{season_number}",
    "person_detail": "/person/{person_id}",
}
