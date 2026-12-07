class ExtractValidationError(Exception):
    pass


def validate_http_status(status_code, allowed_statuses=(200,)):
    if status_code not in allowed_statuses:
        raise ExtractValidationError(
            f"HTTP status không hợp lệ: {status_code} (cho phép: {allowed_statuses})"
        )


def validate_json_object(data, endpoint):
    if not isinstance(data, dict):
        raise ExtractValidationError(
            f"Response từ {endpoint} không phải JSON object (nhận {type(data).__name__})"
        )
    return data


def validate_changes_page(data, endpoint):
    validate_json_object(data, endpoint)
    results = data.get("results")
    if not isinstance(results, list):
        raise ExtractValidationError(
            f"Response từ {endpoint} thiếu mảng 'results' hợp lệ"
        )
    total_pages = data.get("total_pages", 1)
    if isinstance(total_pages, bool) or not isinstance(total_pages, int) or total_pages < 0:
        raise ExtractValidationError(
            f"Response từ {endpoint} có 'total_pages' không hợp lệ: {total_pages!r}"
        )
    return data


def validate_genres_response(data, response_key, endpoint):
    validate_json_object(data, endpoint)
    genres = data.get(response_key)
    if not isinstance(genres, list):
        raise ExtractValidationError(
            f"Response từ {endpoint} thiếu danh sách '{response_key}'"
        )
    for item in genres:
        if not isinstance(item, dict):
            raise ExtractValidationError(f"Phần tử genre không phải dict tại {endpoint}")
        item_id = item.get("id")
        if isinstance(item_id, bool) or not isinstance(item_id, int):
            raise ExtractValidationError(
                f"Phần tử genre thiếu 'id' kiểu int hợp lệ tại {endpoint}: {item!r}"
            )
    return genres


def validate_detail_record(data, entity, endpoint, require_non_empty_id=True):
    validate_json_object(data, endpoint)
    if require_non_empty_id:
        record_id = data.get("id")
        if isinstance(record_id, bool) or not isinstance(record_id, int):
            raise ExtractValidationError(
                f"Bản ghi {entity} từ {endpoint} thiếu 'id' kiểu int hợp lệ: {record_id!r}"
            )
    if entity == "tv" and "seasons" in data and data["seasons"] is not None:
        if not isinstance(data["seasons"], list):
            raise ExtractValidationError(
                f"Bản ghi tv từ {endpoint} có trường 'seasons' không phải list"
            )
    return data
