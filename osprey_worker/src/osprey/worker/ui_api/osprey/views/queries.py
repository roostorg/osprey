from http.client import BAD_REQUEST
from typing import Any

from flask import Blueprint, Response, abort, jsonify, request
from osprey.engine.ast_validator.validation_context import ValidationFailed
from osprey.worker.lib.storage.queries import Query

from ..lib.auth import get_current_user_email
from ..lib.druid import parse_query_filter
from ..lib.marshal import marshal_with
from ..validators.queries import CreateQueryRequest, ValidateQueryRequest

blueprint = Blueprint('queries', __name__)


@blueprint.route('/queries/query', methods=['POST'])
@marshal_with(CreateQueryRequest)
def create_query_record(request_model: CreateQueryRequest) -> Any:
    query = Query()
    query.executed_by = get_current_user_email()
    query.query_filter = request_model.query_filter
    # DateTimeRangeType is unstubbed, so mypy sees the column as Column[Any].
    query.date_range = request_model.date_range  # type: ignore[assignment]
    query.top_n = request_model.top_n
    query.sort_order = request_model.sort_order

    query.insert(commit=True)
    return jsonify(query.serialize())


@blueprint.route('/queries', methods=['GET'])
def get_queries() -> Any:
    before: int | None = request.args.get('before')
    user_email = request.args.get('user_email')

    if user_email:
        queries = Query.get_all_for_user(user_email=user_email, before=before)
    else:
        queries = Query.get_all(before=before)

    return jsonify([query.serialize() for query in queries])


@blueprint.route('/queries/validate', methods=['POST'])
@marshal_with(ValidateQueryRequest)
def validate_query(request_model: ValidateQueryRequest) -> Any:
    query_filter = request_model.query_filter

    try:
        parse_query_filter(query_filter)
    except ValidationFailed as e:
        abort(Response(response=e.rendered(), status=BAD_REQUEST))

    return query_filter


@blueprint.route('/queries/user-emails', methods=['GET'])
def get_users() -> Any:
    return jsonify(Query.get_all_user_emails())
