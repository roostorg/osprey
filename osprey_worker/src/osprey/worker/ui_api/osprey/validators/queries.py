from osprey.worker.lib.storage.queries import SortOrder
from osprey.worker.ui_api.osprey.lib.marshal import JsonBodyMarshaller, ViewArgAndOptionalJsonBodyMarshaller
from pydantic import BaseModel


class QueryRecordData(BaseModel):
    """A query as the UI records it in history: the fields of a `Query` row it supplies."""

    query_filter: str
    # `[start, end]` as ISO timestamps, stored as sent in the `date_range` range column.
    date_range: list[str]
    top_n: list[str]
    sort_order: SortOrder = SortOrder.DESCENDING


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
