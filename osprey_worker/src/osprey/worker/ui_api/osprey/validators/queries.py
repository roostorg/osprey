from datetime import datetime

from osprey.worker.lib.storage.queries import SortOrder
from osprey.worker.ui_api.osprey.lib.marshal import JsonBodyMarshaller, ViewArgAndOptionalJsonBodyMarshaller
from pydantic import BaseModel, validator


class QueryRecordData(BaseModel):
    """A query as the UI records it in history: the fields of a `Query` row it supplies."""

    query_filter: str
    # `[start, end]` as ISO timestamps. Kept as the strings sent, because that is what the
    # `date_range` range column binds; the validator only checks them, so a bad range is a
    # 400 here rather than a database error at insert.
    date_range: list[str]
    top_n: list[str]
    sort_order: SortOrder = SortOrder.DESCENDING

    @validator('date_range')
    def _is_a_start_and_end(cls, value: list[str]) -> list[str]:
        if len(value) != 2:
            raise ValueError('must be [start, end]')
        try:
            start, end = (datetime.fromisoformat(bound) for bound in value)
        except ValueError:
            raise ValueError('bounds must be ISO 8601 timestamps') from None
        try:
            reversed_range = start > end
        except TypeError:
            raise ValueError('bounds must both have a timezone, or both not') from None
        if reversed_range:
            raise ValueError('start must not be after end')
        return value


class CreateQueryRequest(QueryRecordData, JsonBodyMarshaller):
    pass


class ValidateQueryRequest(BaseModel, JsonBodyMarshaller):
    query_filter: str


class CreateSavedQueryRequest(BaseModel, JsonBodyMarshaller):
    query_id: int
    name: str


class UpdateSavedQueryRequest(BaseModel, ViewArgAndOptionalJsonBodyMarshaller):
    saved_query_id: int
    name: str
    query: QueryRecordData | None = None
