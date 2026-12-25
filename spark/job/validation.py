"""Great Expectations (GX Core 1.x) validation of Spark micro-batches.

The suite runs directly against the Spark DataFrame of each micro-batch
(Spark execution engine, no pandas conversion). With result_format=COMPLETE
and ``unexpected_index_column_names`` GX returns the ``_row_id`` of every
failing row, which lets us split the batch into good and bad rows and attach a
human-readable failure reason to each bad row.
"""
from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import dataclass, field

import great_expectations as gx
import great_expectations.expectations as gxe
from great_expectations.data_context.types.base import ProgressBarsConfig

ROW_ID = "_row_id"
VALID_EVENT_TYPES = ["page_view", "click", "add_to_cart", "remove_from_cart", "checkout", "purchase"]


def build_expectations() -> list:
    return [
        gxe.ExpectColumnValuesToNotBeNull(column="event_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="user_id"),
        gxe.ExpectColumnValuesToBeBetween(column="user_id", min_value=1, max_value=10_000_000),
        gxe.ExpectColumnValuesToNotBeNull(column="session_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="event_type"),
        gxe.ExpectColumnValuesToBeInSet(column="event_type", value_set=VALID_EVENT_TYPES),
        gxe.ExpectColumnValuesToNotBeNull(column="page"),
        gxe.ExpectColumnValuesToNotBeNull(column="event_ts"),
        gxe.ExpectColumnValuesToBeBetween(column="duration_ms", min_value=0, max_value=3_600_000),
        gxe.ExpectColumnValuesToBeBetween(column="price", min_value=0, max_value=100_000),
    ]


def _num(v):
    return f"{v:g}" if isinstance(v, (int, float)) else v


def describe(exp_cfg: dict) -> str:
    """Short reason string, e.g. ``event_type not in set`` or ``price between [0, 100000]``."""
    etype = exp_cfg["type"]
    kw = exp_cfg["kwargs"]
    col = kw.get("column")
    if etype == "expect_column_values_to_not_be_null":
        return f"{col} is null"
    if etype == "expect_column_values_to_be_in_set":
        return f"{col} not in allowed set"
    if etype == "expect_column_values_to_be_between":
        return f"{col} outside [{_num(kw.get('min_value'))}, {_num(kw.get('max_value'))}]"
    return f"{etype}({col})"


@dataclass
class ValidationOutcome:
    success: bool
    reasons_by_row: dict[str, list[str]] = field(default_factory=dict)
    duration_ms: int = 0
    stats: dict = field(default_factory=dict)


class MicroBatchValidator:
    """Builds an ephemeral GX context once and validates each micro-batch."""

    def __init__(self) -> None:
        self.context = gx.get_context(mode="ephemeral")
        # tqdm bars per micro-batch would flood the streaming logs
        self.context.variables.progress_bars = ProgressBarsConfig(globally=False)
        ds = self.context.data_sources.add_spark(name="kafka_stream")
        asset = ds.add_dataframe_asset(name="clickstream_microbatch")
        self.batch_definition = asset.add_batch_definition_whole_dataframe("microbatch")
        suite = gx.ExpectationSuite(name="clickstream_suite")
        for exp in build_expectations():
            suite.add_expectation(exp)
        self.suite = self.context.suites.add(suite)
        self.result_format = {
            "result_format": "COMPLETE",
            "unexpected_index_column_names": [ROW_ID],
            "return_unexpected_index_query": False,
        }

    def validate(self, df) -> ValidationOutcome:
        t0 = time.perf_counter()
        batch = self.batch_definition.get_batch(batch_parameters={"dataframe": df})
        result = batch.validate(self.suite, result_format=self.result_format)
        reasons: dict[str, list[str]] = defaultdict(list)
        for r in result.results:
            if r.success:
                continue
            cfg = r.expectation_config.to_json_dict()
            reason = describe(cfg)
            for idx in r.result.get("unexpected_index_list") or []:
                row_id = idx[ROW_ID] if isinstance(idx, dict) else idx
                reasons[str(row_id)].append(reason)
        return ValidationOutcome(
            success=bool(result.success),
            reasons_by_row=dict(reasons),
            duration_ms=int((time.perf_counter() - t0) * 1000),
            stats=result.statistics,
        )
