import io
import json

from minio import Minio
from minio.commonconfig import ENABLED, Filter
from minio.error import S3Error
from minio.lifecycleconfig import Expiration, LifecycleConfig, Rule


def is_s3_uri(value):
    return isinstance(value, str) and value.startswith("s3://")


def parse_s3_uri(uri):
    if not is_s3_uri(uri):
        raise ValueError(f"URI MinIO không hợp lệ: {uri!r}")
    rest = uri[5:]
    if "/" not in rest:
        bucket = rest.strip()
        key = ""
    else:
        bucket, key = rest.split("/", 1)
    if not bucket.strip():
        raise ValueError(f"URI MinIO thiếu tên bucket: {uri!r}")
    return bucket.strip(), key.lstrip("/")


class MinioStorage:
    def __init__(
        self,
        endpoint,
        access_key,
        secret_key,
        bucket,
        secure=False,
        client=None,
    ):
        self.bucket = str(bucket).strip()
        if not self.bucket:
            raise ValueError("Thiếu tên bucket MinIO")
        if client is not None:
            self.client = client
        else:
            missing = [
                name
                for name, val in [
                    ("MINIO_ENDPOINT", endpoint),
                    ("MINIO_ACCESS_KEY", access_key),
                    ("MINIO_SECRET_KEY", secret_key),
                ]
                if not val
            ]
            if missing:
                raise ValueError(f"Thiếu cấu hình MinIO: {', '.join(missing)}")
            self.client = Minio(
                endpoint,
                access_key=access_key,
                secret_key=secret_key,
                secure=bool(secure),
            )

    def build_uri(self, key_or_prefix):
        return f"s3://{self.bucket}/{str(key_or_prefix).lstrip('/')}"

    def _sync_lifecycle_rule(self, target_days, prefix=""):
        normalized_prefix = str(prefix or "").lstrip("/")
        target_rule_id = (
            "expire-raw-objects"
            if not normalized_prefix
            else f"expire-raw-{normalized_prefix.rstrip('/')}"
        )

        existing_rules = []
        try:
            current_config = self.client.get_bucket_lifecycle(self.bucket)
            if current_config is not None and current_config.rules:
                existing_rules = list(current_config.rules)
        except S3Error as exc:
            if exc.code not in {"NoSuchLifecycleConfiguration", "NoSuchBucket"}:
                raise

        for rule in existing_rules:
            rule_prefix = rule.rule_filter.prefix if rule.rule_filter is not None else ""
            rule_days = rule.expiration.days if rule.expiration is not None else None
            if (
                rule.rule_id == target_rule_id
                and rule.status == ENABLED
                and (rule_prefix or "") == normalized_prefix
                and rule_days == target_days
            ):
                return

        updated_rules = [rule for rule in existing_rules if rule.rule_id != target_rule_id]
        updated_rules.append(
            Rule(
                ENABLED,
                rule_filter=Filter(prefix=normalized_prefix),
                rule_id=target_rule_id,
                expiration=Expiration(days=target_days),
            )
        )
        self.client.set_bucket_lifecycle(self.bucket, LifecycleConfig(updated_rules))

    def ensure_bucket(self, retention_days=None, prefix=""):
        if not self.client.bucket_exists(self.bucket):
            self.client.make_bucket(self.bucket)

        if retention_days is None or int(retention_days) <= 0:
            return

        self._sync_lifecycle_rule(int(retention_days), prefix=prefix)

    def put_bytes(self, object_key, data, content_type="application/octet-stream"):
        payload = bytes(data)
        self.client.put_object(
            self.bucket,
            str(object_key).lstrip("/"),
            io.BytesIO(payload),
            length=len(payload),
            content_type=content_type,
        )

    def get_bytes(self, object_key):
        try:
            response = self.client.get_object(self.bucket, str(object_key).lstrip("/"))
        except S3Error as exc:
            if exc.code in {"NoSuchKey", "NoSuchObject"}:
                raise FileNotFoundError(object_key) from exc
            raise
        try:
            return response.read()
        finally:
            response.close()
            response.release_conn()

    def put_json(self, object_key, payload):
        encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.put_bytes(object_key, encoded, content_type="application/json")

    def get_json(self, object_key):
        return json.loads(self.get_bytes(object_key).decode("utf-8"))

    def remove(self, object_key):
        self.client.remove_object(self.bucket, str(object_key).lstrip("/"))

    def list_keys(self, prefix):
        return (obj.object_name for obj in self.client.list_objects(
            self.bucket, prefix=prefix.lstrip("/"), recursive=True
        ))

    def list_success_markers(self, prefix):
        found = []
        for obj in self.client.list_objects(
            self.bucket, prefix=str(prefix).lstrip("/"), recursive=True
        ):
            if obj.object_name.endswith("/_SUCCESS"):
                found.append((obj.object_name, obj.last_modified))
        return found

    def exists(self, object_key):
        try:
            self.client.stat_object(self.bucket, str(object_key).lstrip("/"))
            return True
        except S3Error as exc:
            if exc.code in {"NoSuchKey", "NoSuchObject", "NoSuchBucket"}:
                return False
            raise
