from datetime import datetime, timedelta, timezone

from dateutil import parser
from osprey.engine.language_types.time_delta import TimeDeltaT

from ._prelude import ArgumentsBase, ExecutionContext, UDFBase
from .categories import UdfCategories

_ZERO_TIMEDELTA = timedelta()


class Arguments(ArgumentsBase):
    timestamp: str


def convert_js_timestamp_to_python(timestamp: str) -> str:
    # Date is str len 10, time is HH:MM:SS.ffffff (15), includes the 'T'
    timestamp = timestamp[:26] + '+00:00'
    return timestamp


def _assume_utc_if_naive(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


class TimeSince(UDFBase[Arguments, TimeDeltaT]):
    """Returns a `TimeDeltaT` representing the amount of time between the provided timestamp and now.

    Timestamps without a UTC offset are assumed to be in UTC.
    """

    category = UdfCategories.DATETIME

    def execute(self, execution_context: ExecutionContext, arguments: Arguments) -> TimeDeltaT:
        timestamp = arguments.timestamp
        parsed = _assume_utc_if_naive(parser.parse(timestamp))
        action_time = _assume_utc_if_naive(execution_context.get_action_time())
        return TimeDeltaT(max(action_time - parsed, _ZERO_TIMEDELTA))
