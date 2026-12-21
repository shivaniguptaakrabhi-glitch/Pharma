"""Schedules for automated periodic Bronze crawling (also runs on-demand when triggered manually)."""

from dagster import DefaultScheduleStatus, ScheduleDefinition

from pharma_pipeline.jobs import bronze_map_job

bronze_crawl_schedule = ScheduleDefinition(
    name="bronze_crawl_schedule",
    job=bronze_map_job,
    cron_schedule="0 2 * * 0",  # Weekly Sunday 02:00 IST
    execution_timezone="Asia/Kolkata",
    default_status=DefaultScheduleStatus.RUNNING,
    description=(
        "Weekly URL discovery on 1mg.com (also supports manual on-demand triggers anytime); "
        "downstream sensors automatically trigger Bronze -> R2 -> Silver -> Gold."
    ),
)
