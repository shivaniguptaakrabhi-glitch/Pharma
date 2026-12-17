"""Schedules for automated periodic Bronze crawling."""

from dagster import DefaultScheduleStatus, ScheduleDefinition

from pharma_pipeline.jobs import bronze_map_job

bronze_crawl_schedule = ScheduleDefinition(
    name="bronze_crawl_schedule",
    job=bronze_map_job,
    cron_schedule="0 2 * * 0",  # Weekly Sunday 02:00 IST
    execution_timezone="Asia/Kolkata",
    default_status=DefaultScheduleStatus.STOPPED,
    description=(
        "Weekly URL discovery on 1mg.com; downstream automation triggers Bronze partition crawling, "
        "which uploads to R2 and feeds Silver -> Gold."
    ),
)
