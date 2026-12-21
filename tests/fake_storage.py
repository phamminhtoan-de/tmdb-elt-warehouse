from datetime import datetime, timezone
import json


class FakeMinioStorage:
    def __init__(self, bucket="tmdb-raw"):
        self.bucket = bucket
        self.objects = {}
        self.modified = {}
        self.ensured_retention_days = None
        self.get_bytes_calls = []

    def reset_counters(self):
        self.get_bytes_calls = []

    def parquet_read_count(self):
        return sum(1 for key, _ in self.get_bytes_calls if key.endswith(".parquet"))

    def parquet_bytes_read(self):
        return sum(size for key, size in self.get_bytes_calls if key.endswith(".parquet"))

    def build_uri(self, key_or_prefix):
        return f"s3://{self.bucket}/{str(key_or_prefix).lstrip('/')}"

    def ensure_bucket(self, retention_days=None):
        self.ensured_retention_days = retention_days

    def put_bytes(self, object_key, data, content_type="application/octet-stream"):
        self.objects[str(object_key).lstrip("/")] = bytes(data)

    def get_bytes(self, object_key):
        key = str(object_key).lstrip("/")
        if key not in self.objects:
            raise FileNotFoundError(key)
        data = self.objects[key]
        self.get_bytes_calls.append((key, len(data)))
        return data

    def put_json(self, object_key, payload):
        self.put_bytes(
            object_key,
            json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            content_type="application/json",
        )

    def get_json(self, object_key):
        return json.loads(self.get_bytes(object_key).decode("utf-8"))

    def exists(self, object_key):
        return str(object_key).lstrip("/") in self.objects

    def remove(self, object_key):
        key = str(object_key).lstrip("/")
        self.objects.pop(key, None)
        self.modified.pop(key, None)

    def list_success_markers(self, prefix):
        prefix = str(prefix).lstrip("/")
        return [
            (key, self.modified.get(key, datetime.now(timezone.utc)))
            for key in sorted(self.objects)
            if key.startswith(prefix) and key.endswith("/_SUCCESS")
        ]
