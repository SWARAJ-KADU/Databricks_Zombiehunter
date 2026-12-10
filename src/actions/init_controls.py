"""Persistent workflow state. No action state is owned by a materialized view."""
from src.common import table


def initialize(spark, settings):
    spark.sql(f'''CREATE TABLE IF NOT EXISTS {table(settings, 'review_requests')} (
        request_id STRING, recommendation_id STRING, asset_id STRING, asset_name STRING,
        owner STRING, recommended_action STRING, detection_reason STRING, source_mode STRING,
        estimated_monthly_savings DECIMAL(28, 8), cost_currency STRING,
        evaluated_at TIMESTAMP, last_seen_at TIMESTAMP, is_current BOOLEAN,
        decision STRING, reviewer STRING, decision_at TIMESTAMP, reviewed_evaluated_at TIMESTAMP, notes STRING,
        notification_status STRING, notification_attempt_at TIMESTAMP, notification_error STRING,
        action_status STRING
    ) USING DELTA''')
    spark.sql(f'''CREATE TABLE IF NOT EXISTS {table(settings, 'action_history')} (
        action_id STRING, request_id STRING, asset_id STRING, operation STRING,
        status STRING, actor STRING, recorded_at TIMESTAMP, previous_configuration STRING,
        new_configuration STRING, detail STRING
    ) USING DELTA''')
