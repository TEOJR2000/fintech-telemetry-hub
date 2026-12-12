#!/usr/bin/env python3
"""PyFlink DataStream job for FinTech telemetry."""

import json
from datetime import datetime, timezone

from pyflink.common import Duration, Row, WatermarkStrategy, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.datastream import (
    StreamExecutionEnvironment,
    RuntimeExecutionMode,
    OutputTag,
)
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaOffsetsInitializer,
    DeliveryGuarantee,
)
from pyflink.datastream.functions import (
    AggregateFunction,
    KeyedCoProcessFunction,
    KeyedProcessFunction,
    ProcessWindowFunction,
)
from pyflink.datastream.connectors.jdbc import (
    JdbcConnectionOptions,
    JdbcExecutionOptions,
    JdbcSink,
)
from pyflink.java_gateway import get_gateway
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor
from pyflink.datastream.window import SlidingEventTimeWindows, TumblingEventTimeWindows
from pyflink.util.java_utils import to_jarray

from pipeline_logic import (
    aggregate_sliding_window,
    aggregate_tumbling_window,
    is_late,
)


BOOTSTRAP_SERVERS = "kafka:9092"
DEDUP_STATE_TTL_HOURS = 24
LATE_EVENT_TAG_ID = "late-events"
LATE_EVENT_TAG = OutputTag(LATE_EVENT_TAG_ID, Types.STRING())


def parse_iso_time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000


def make_kafka_source(topic, group_id):
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_topics(topic)
        .set_group_id(group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def make_kafka_sink(topic):
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(BOOTSTRAP_SERVERS)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .set_transactional_id_prefix(f"flink-{topic}")
        .set_property("transaction.timeout.ms", "600000")
        .build()
    )


class PaymentLateDetector(KeyedProcessFunction):
    def __init__(self, late_tag_id):
        self.late_tag_id = late_tag_id
        self.seen_events = None

    def open(self, runtime_context):
        descriptor = MapStateDescriptor("seen-payment-events", Types.STRING(), Types.BOOLEAN())
        descriptor.enable_time_to_live(
            type(self).ttl_config()
        )
        self.seen_events = runtime_context.get_map_state(descriptor)

    @staticmethod
    def ttl_config():
        from pyflink.datastream.state import StateTtlConfig

        return StateTtlConfig.new_builder(Time.hours(DEDUP_STATE_TTL_HOURS)).build()

    def process_element(self, value, ctx):
        try:
            payment = json.loads(value)
            event_id = payment["event_id"]
        except (json.JSONDecodeError, KeyError, TypeError) as error:
            ctx.output(
                OutputTag(self.late_tag_id, Types.STRING()),
                json.dumps({"raw": str(value), "reason": str(error)}, default=str),
            )
            return

        event_time = int(parse_iso_time(payment["event_time"]))
        watermark = ctx.timer_service().current_watermark()
        if is_late(event_time, watermark):
            ctx.output(
                OutputTag(self.late_tag_id, Types.STRING()),
                json.dumps({
                    "event_id": event_id,
                    "account_id": payment["account_id"],
                    "event_time": payment["event_time"],
                    "reason": "late_after_watermark",
                    "watermark": ctx.timer_service().current_watermark(),
                }),
            )
            return

        if self.seen_events.contains(event_id):
            ctx.output(
                OutputTag(self.late_tag_id, Types.STRING()),
                json.dumps({
                    "event_id": event_id,
                    "account_id": payment["account_id"],
                    "event_time": payment["event_time"],
                    "reason": "duplicate_event",
                    "watermark": ctx.timer_service().current_watermark(),
                }),
            )
            return

        self.seen_events.put(event_id, True)
        yield json.dumps(payment)


class ProfileCoProcess(KeyedCoProcessFunction):
    """Latest account profile enrichment with TTL-backed keyed state."""

    def open(self, runtime_context):
        descriptor = ValueStateDescriptor(
            "account-profile",
            Types.ROW([Types.STRING(), Types.INT(), Types.FLOAT()]),
        )
        from pyflink.datastream.state import StateTtlConfig

        descriptor.enable_time_to_live(
            StateTtlConfig.new_builder(Time.hours(DEDUP_STATE_TTL_HOURS)).build()
        )
        self.profile_state = runtime_context.get_state(descriptor)

    def process_element1(self, payment, ctx):
        payment = json.loads(payment)
        profile = self.profile_state.value()
        result = dict(payment)
        if profile is None:
            result["tier"] = "unknown"
            result["risk_score"] = -1
            result["credit_limit"] = 0.0
        else:
            result["tier"], result["risk_score"], result["credit_limit"] = profile
        yield json.dumps(result)

    def process_element2(self, profile, ctx):
        profile = json.loads(profile)
        self.profile_state.update((
            profile["tier"],
            int(profile["risk_score"]),
            float(profile["credit_limit"]),
        ))


class RegionalTransactionAggregate(ProcessWindowFunction):
    def process(self, region, context, elements):
        values = [
            json.loads(value) if isinstance(value, str) else value
            for value in elements
        ]
        yield json.dumps(aggregate_tumbling_window(
            region,
            values,
            context.window().start,
            context.window().end,
        ))


class SlidingAverageAggregate(AggregateFunction):
    def create_accumulator(self):
        return 0, 0.0

    def add(self, payment, accumulator):
        payment = json.loads(payment) if isinstance(payment, str) else payment
        return accumulator[0] + 1, accumulator[1] + float(payment["amount"])

    def get_result(self, accumulator):
        count, total = accumulator
        average = total / count if count else 0.0
        return json.dumps({
            "window_count": count,
            "window_average": round(average, 2),
        })

    def merge(self, accumulator_a, accumulator_b):
        return (
            accumulator_a[0] + accumulator_b[0],
            accumulator_a[1] + accumulator_b[1],
        )


class SlidingTransactionWindow(ProcessWindowFunction):
    def process(self, account_id, context, elements):
        values = [
            json.loads(value) if isinstance(value, str) else value
            for value in elements
        ]
        if values:
            yield json.dumps(aggregate_sliding_window(
                account_id,
                values,
                context.window().start,
                context.window().end,
            ))


def window_metric_to_row(value):
    metric = json.loads(value)
    return Row(
        datetime.fromisoformat(metric["window_start"]),
        metric["region"],
        metric["transaction_count"],
        metric["total_amount"],
        metric["avg_amount"],
    )


def make_jdbc_sink(sql, row_type_info, connection_options, execution_options):
    gateway = get_gateway()
    sql_types = [
        gateway.jvm.org.apache.flink.connector.jdbc.utils.JdbcTypeUtil
        .typeInformationToSqlType(field_type.get_java_type_info())
        for field_type in row_type_info.get_field_types()
    ]
    j_sql_types = to_jarray(gateway.jvm.int, sql_types)
    row_output_format = gateway.jvm.Class.forName(
        "org.apache.flink.connector.jdbc.internal.RowJdbcOutputFormat",
        False,
        gateway.jvm.Thread.currentThread().getContextClassLoader(),
    )
    int_array_type = to_jarray(gateway.jvm.int, []).getClass()
    builder_method = row_output_format.getDeclaredMethod(
        "createRowJdbcStatementBuilder",
        to_jarray(gateway.jvm.Class, [int_array_type]),
    )
    builder_method.setAccessible(True)
    statement_builder = builder_method.invoke(
        None,
        to_jarray(gateway.jvm.Object, [j_sql_types]),
    )
    java_sink = gateway.jvm.org.apache.flink.connector.jdbc.JdbcSink.sink(
        sql,
        statement_builder,
        execution_options._j_jdbc_execution_options,
        connection_options._j_jdbc_connection_options,
    )
    return JdbcSink(java_sink)


class SessionActivityProcess(KeyedProcessFunction):
    """Dynamic-gap session grouping: inactivity gap comes from account activity."""

    def open(self, runtime_context):
        descriptor = ValueStateDescriptor(
            "session-state",
            Types.ROW([
                Types.STRING(),
                Types.LONG(),
                Types.INT(),
                Types.LONG(),
                Types.LONG(),
            ]),
        )
        from pyflink.datastream.state import StateTtlConfig

        descriptor.enable_time_to_live(
            StateTtlConfig.new_builder(Time.hours(48)).build()
        )
        self.session_state = runtime_context.get_state(descriptor)

    def process_element(self, value, ctx):
        activity = json.loads(value)
        event_time = int(parse_iso_time(activity["event_time"]))
        session = self.session_state.value()
        device = activity["device"]
        gap_ms = 30 * 60 * 1000 if device in ("ios", "android") else 15 * 60 * 1000

        if session is None:
            session_id = activity["session_id"]
            start_time = event_time
            count = 1
            previous_event_time = event_time
            gap_ms = gap_ms
        else:
            session_id, start_time, count, previous_event_time, previous_gap_ms = session
            if event_time - previous_event_time > gap_ms:
                session_id = activity["session_id"]
                start_time = event_time
                count = 1
            else:
                count += 1

        self.session_state.update((session_id, start_time, count, event_time, gap_ms))
        ctx.timer_service().register_event_time_timer(event_time + gap_ms)
        yield json.dumps({
            "account_id": activity["account_id"],
            "session_id": session_id,
            "session_start": datetime.fromtimestamp(start_time / 1000, timezone.utc).isoformat(),
            "event_count": count,
            "gap_ms": gap_ms,
            "event_time": activity["event_time"],
        })

    def on_timer(self, timestamp, ctx):
        session = self.session_state.value()
        if session is not None:
            session_id, _start_time, count, last_event_time, gap_ms = session
            if timestamp < last_event_time + gap_ms:
                return
            yield json.dumps({
                "account_id": ctx.get_current_key(),
                "session_id": session_id,
                "session_closed_at": datetime.fromtimestamp(timestamp / 1000, timezone.utc).isoformat(),
                "event_count": count,
                "reason": "session_gap_elapsed",
            })
            self.session_state.clear()


def build_environment():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.set_parallelism(1)
    env.enable_checkpointing(30_000)
    env.get_checkpoint_config().set_checkpoint_timeout(120_000)
    env.get_checkpoint_config().set_checkpointing_mode(
        __import__("pyflink.datastream.checkpointing_mode", fromlist=["CheckpointingMode"]).CheckpointingMode.EXACTLY_ONCE
    )
    env.get_checkpoint_config().set_min_pause_between_checkpoints(10_000)
    return env


def build_job():
    env = build_environment()

    payment_source = make_kafka_source("payment-transactions", "flink-payment-analytics")
    profile_source = make_kafka_source("account-profiles", "flink-profile-enrichment")
    activity_source = make_kafka_source("user-activity-logs", "flink-session-analytics")

    payment_stream = env.from_source(
        payment_source,
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(30))
        .with_timestamp_assigner(
            lambda event, _timestamp: int(parse_iso_time(json.loads(event)["event_time"]))
        ),
        "payment-source",
    )

    keyed_payments = payment_stream.key_by(
        lambda value: json.loads(value)["account_id"]
    )
    payment_output = keyed_payments.process(PaymentLateDetector(LATE_EVENT_TAG_ID))
    late_events = payment_output.get_side_output(LATE_EVENT_TAG)

    profile_stream = env.from_source(
        profile_source,
        WatermarkStrategy.for_monotonous_timestamps()
        .with_timestamp_assigner(
            lambda event, _timestamp: int(parse_iso_time(json.loads(event)["updated_at"]))
        ),
        "profile-source",
    )

    enriched = (
        payment_output
        .key_by(lambda value: json.loads(value)["account_id"])
        .connect(
            profile_stream
            .key_by(lambda value: json.loads(value)["account_id"])
        )
        .process(ProfileCoProcess())
    )

    regional = (
        enriched
        .key_by(lambda payment: json.loads(payment)["region"])
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .process(RegionalTransactionAggregate())
    )

    sliding = (
        enriched
        .key_by(
            lambda payment:
            json.loads(payment)["account_id"]
            if isinstance(payment, str)
            else payment["account_id"]
        )
        .window(SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1)))
        .process(SlidingTransactionWindow())
    )

    activity_stream = env.from_source(
        activity_source,
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(30))
        .with_timestamp_assigner(
            lambda event, _timestamp: int(parse_iso_time(json.loads(event)["event_time"]))
        ),
        "activity-source",
    )

    sessions = (
        activity_stream
        .key_by(lambda event: json.loads(event)["account_id"])
        .process(SessionActivityProcess())
    )

    late_events.map(
        lambda value: value if isinstance(value, str) else json.dumps(value),
        output_type=Types.STRING(),
    ).sink_to(make_kafka_sink("payment-transactions-dlq"))

    regional.sink_to(make_kafka_sink("transaction-window-metrics"))
    regional.map(
        window_metric_to_row,
        output_type=Types.ROW_NAMED(
            ["window_start", "region", "transaction_count", "total_amount", "avg_amount"],
            [Types.SQL_TIMESTAMP(), Types.STRING(), Types.LONG(), Types.DOUBLE(), Types.DOUBLE()],
        ),
    ).add_sink(
        make_jdbc_sink(
            """
            INSERT INTO transaction_window_metrics
                (window_start, region, transaction_count, total_amount, avg_amount)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (window_start, region)
            DO UPDATE SET
                transaction_count = EXCLUDED.transaction_count,
                total_amount = EXCLUDED.total_amount,
                avg_amount = EXCLUDED.avg_amount
            """,
            Types.ROW_NAMED(
                ["window_start", "region", "transaction_count", "total_amount", "avg_amount"],
                [Types.SQL_TIMESTAMP(), Types.STRING(), Types.LONG(), Types.DOUBLE(), Types.DOUBLE()],
            ),
            JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
            .with_url("jdbc:postgresql://postgres:5432/telemetry")
            .with_driver_name("org.postgresql.Driver")
            .with_user_name("telemetry")
            .with_password("telemetry_local")
            .build(),
            JdbcExecutionOptions.builder()
            .with_batch_interval_ms(1000)
            .with_batch_size(100)
            .with_max_retries(3)
            .build(),
        )
    )
    sliding.sink_to(make_kafka_sink("transaction-velocity-alerts"))
    sessions.sink_to(make_kafka_sink("user-session-metrics"))

    env.execute("Real-Time FinTech and Operations Telemetry")


if __name__ == "__main__":
    build_job()
