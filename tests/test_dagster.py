"""Dagster definition sanity tests: silver/gold, static partitions, inline check, 2 jobs."""

import json
from unittest.mock import patch

import pytest
from dagster import StaticPartitionsDefinition

from pharma_pipeline import defs
from pharma_pipeline.assets.bronze import bronze_mapped_urls, bronze_r2_partitions
from pharma_pipeline.assets.gold import (
    GOLD_AUTOMATION,
    gold_child_quality_check,
    gold_child_tables,
    gold_medicines,
    gold_quality_check,
)
from pharma_pipeline.assets.silver import SHARDS_PARTITIONS, silver_postgres_medicines
from pharma_pipeline.constants import BRONZE_POOL, POSTGRES_POOL, RUN_RETRY_ONLY_ON_CRASH_TAGS


def test_dagster_defs_structure():
    graph = defs.resolve_asset_graph()
    asset_keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    assert asset_keys == {
        "bronze_mapped_urls",
        "bronze_r2_partitions",
        "silver_postgres_medicines",
        "gold_medicines",
        "gold_child_tables",
    }

    assert isinstance(SHARDS_PARTITIONS, StaticPartitionsDefinition)
    assert SHARDS_PARTITIONS.get_partition_keys() == [f"part_{i:02d}" for i in range(1, 11)]
    assert bronze_mapped_urls.partitions_def is None
    assert bronze_r2_partitions.partitions_def == SHARDS_PARTITIONS
    assert silver_postgres_medicines.partitions_def == SHARDS_PARTITIONS
    assert gold_medicines.partitions_def is None
    assert gold_child_tables.partitions_def is None

    # Silver enforces its hard gate before commit; its asset check is a non-blocking warning.
    # Gold checks are blocking so gold_child_tables doesn't run if gold_medicines integrity fails.
    assert next(iter(silver_postgres_medicines.check_specs)).blocking is False
    assert next(iter(gold_quality_check.check_specs)).blocking is True
    assert next(iter(gold_child_quality_check.check_specs)).blocking is True

    # 4 jobs (bronze map, bronze partitions, silver partitions, gold), 1 weekly crawl schedule, 3 sensors
    bronze_map_job = defs.resolve_job_def("bronze_map_job")
    bronze_job = defs.resolve_job_def("bronze_job")
    silver_job = defs.resolve_job_def("silver_job")
    gold_job = defs.resolve_job_def("gold_job")
    assert bronze_map_job.partitions_def is None
    assert bronze_job.partitions_def == SHARDS_PARTITIONS
    assert silver_job.partitions_def == SHARDS_PARTITIONS
    assert gold_job.partitions_def is None
    assert len(defs.jobs) == 4
    assert {s.name for s in (defs.schedules or [])} == {"bronze_crawl_schedule"}
    assert {s.name for s in (defs.sensors or [])} == {
        "bronze_automation_sensor",
        "urls_txt_sensor",
        "r2_shards_sensor",
        "gold_automation_sensor",
    }


def test_silver_job_single_partition_in_process_pass_and_error_handling(monkeypatch, tmp_path, capsys):
    from dagster import AssetCheckSeverity, Failure

    from silver.dlt_loader import SilverQualityGateError

    for k in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET_NAME", "DATABASE_URL"):
        monkeypatch.setenv(k, "dummy")

    part_file = tmp_path / "part_01.json"
    part_file.write_text(json.dumps([{"medicine_id": "1mg_1", "medicineName": "Dolo"}]), encoding="utf-8")

    ok_stats = {
        "records_read": 20,
        "normalized": 20,
        "duplicates": 0,
        "conflicting_duplicates": 0,
        "unchanged": 0,
        "submitted": 20,
        "quarantined": 0,
        "quarantine_pruned": 0,
        "error_rate": 0.0,
        "dlt_normalized_rows": 20,
        "dlt_quarantine_rows": 0,
        "inserted": 20,
        "updated": 0,
        "postgres_rows_written": 20,
        "postgres_total_rows": 20,
        "loads_ids": ["load_1"],
        "errors": 0,
        "with_image": 1,
        "with_verified_image": 0,
        "with_mrp": 20,
        "dataset": "pharma",
        "source_key": str(part_file),
        "source_etag": "",
    }
    silver_job = defs.resolve_job_def("silver_job")
    with patch("pharma_pipeline.assets.silver.run_dlt_silver", return_value=ok_stats):
        res_ok = silver_job.execute_in_process(
            partition_key="part_01",
            run_config={"ops": {"silver_postgres_medicines": {"config": {"use_r2_source": False, "json_path": str(part_file)}}}},
        )
    assert res_ok.success is True
    evals_ok = res_ok.get_asset_check_evaluations()
    assert len(evals_ok) == 1
    assert evals_ok[0].passed is True

    # Above warn_error_rate (0.01) -> non-blocking WARN check fails, warning logged, run still succeeds
    warn_stats = dict(ok_stats, normalized=19, errors=1, quarantined=1, error_rate=0.05)
    capsys.readouterr()
    with patch("pharma_pipeline.assets.silver.run_dlt_silver", return_value=warn_stats):
        res_warn = silver_job.execute_in_process(
            partition_key="part_01",
            run_config={"ops": {"silver_postgres_medicines": {"config": {"use_r2_source": False, "json_path": str(part_file)}}}},
        )
    assert res_warn.success is True
    err_log = capsys.readouterr().err
    assert "WARNING" in err_log and "1 quarantined" in err_log
    evals_warn = res_warn.get_asset_check_evaluations()
    assert len(evals_warn) == 1
    assert evals_warn[0].passed is False
    assert evals_warn[0].severity == AssetCheckSeverity.WARN
    assert evals_warn[0].metadata["error_rate"].value == 0.05

    # Hard quality gate error from loader -> non-retryable Failure
    with patch(
        "pharma_pipeline.assets.silver.run_dlt_silver",
        side_effect=SilverQualityGateError("Error rate 10% exceeds limit 5% (2/20)", stats=dict(ok_stats, error_rate=0.1)),
    ):
        with pytest.raises(Failure) as exc_info:
            silver_job.execute_in_process(
                partition_key="part_01",
                run_config={"ops": {"silver_postgres_medicines": {"config": {"use_r2_source": False, "json_path": str(part_file)}}}},
            )
    assert exc_info.value.allow_retries is False


def test_r2_upload_partitions_dir_and_r2_shards_sensor_with_legacy_fallback(monkeypatch, tmp_path):
    import boto3
    from dagster import AssetMaterialization, DagsterInstance, SensorResult, build_sensor_context
    from moto import mock_aws

    from bronze.r2_upload import upload_partitions_to_s3
    from pharma_pipeline.constants import SILVER_ASSET_KEY
    from pharma_pipeline.resources import R2Resource
    from pharma_pipeline.sensors import r2_shards_sensor

    monkeypatch.setenv("R2_ACCOUNT_ID", "")
    monkeypatch.setenv("R2_ENDPOINT_URL", "")
    monkeypatch.setenv("S3_ENDPOINT_URL", "")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    partitions_dir = tmp_path / "partitions"
    partitions_dir.mkdir()
    (partitions_dir / "part_01.json").write_text(json.dumps([{"medicine_id": "1mg_1"}]), encoding="utf-8")
    (partitions_dir / "part_02.json").write_text(json.dumps([{"medicine_id": "1mg_2"}]), encoding="utf-8")

    with mock_aws(), DagsterInstance.ephemeral() as instance:
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="pharma-test-bucket")

        keys = upload_partitions_to_s3(partitions_dir, bucket="pharma-test-bucket", prefix="tata-1mg/partitions")
        assert keys == ["tata-1mg/partitions/part_01.json", "tata-1mg/partitions/part_02.json"]

        # Put part_03 only in legacy shards/ (fallback), and put a stale copy of part_01 in shards/ (ignored)
        s3.put_object(
            Bucket="pharma-test-bucket",
            Key="tata-1mg/shards/part_01.json",
            Body=json.dumps([{"medicine_id": "1mg_legacy_ignored"}]),
        )
        s3.put_object(
            Bucket="pharma-test-bucket",
            Key="tata-1mg/shards/part_03.json",
            Body=json.dumps([{"medicine_id": "1mg_3"}]),
        )

        r2 = R2Resource(
            account_id="",
            endpoint_url="",
            access_key_id="test",
            secret_access_key="test",
            region="us-east-1",
            bucket_name="pharma-test-bucket",
            prefix="tata-1mg",
        )
        ctx = build_sensor_context(instance=instance, resources={"r2": r2})
        res1 = r2_shards_sensor(ctx)
        assert isinstance(res1, SensorResult)
        assert [r.partition_key for r in res1.run_requests] == ["part_01", "part_02", "part_03"]
        assert res1.run_requests[0].run_config["ops"]["silver_postgres_medicines"]["config"]["r2_json_key"] == "tata-1mg/partitions/part_01.json"
        assert res1.run_requests[2].run_config["ops"]["silver_postgres_medicines"]["config"]["r2_json_key"] == "tata-1mg/shards/part_03.json"
        for req in res1.run_requests:
            assert req.tags["dagster/concurrency_key"] == POSTGRES_POOL
            assert req.tags["dagster/retry_on_asset_or_op_failure"] == "false"

        # Record successful materializations matching each object's ETag -> sensor skips
        for req in res1.run_requests:
            instance.report_runless_asset_event(
                AssetMaterialization(
                    asset_key=SILVER_ASSET_KEY,
                    partition=req.partition_key,
                    metadata={"source_etag": req.tags["r2_etag"]},
                )
            )
        ctx2 = build_sensor_context(instance=instance, cursor=res1.cursor, resources={"r2": r2})
        res2 = r2_shards_sensor(ctx2)
        assert res2.run_requests == []
        assert res2.skip_reason is not None

        # Modify part_01 -> new ETag triggers only part_01 (attempt=1)
        s3.put_object(
            Bucket="pharma-test-bucket",
            Key="tata-1mg/partitions/part_01.json",
            Body=json.dumps([{"medicine_id": "1mg_1"}, {"medicine_id": "1mg_4"}]),
        )
        ctx3 = build_sensor_context(instance=instance, cursor=res2.cursor, resources={"r2": r2})
        res3 = r2_shards_sensor(ctx3)
        assert [r.partition_key for r in res3.run_requests] == ["part_01"]
        assert res3.run_requests[0].tags["attempt"] == "1"


def test_r2_shards_sensor_retry_cooldown_and_recovery_probe_backoff():
    from pharma_pipeline.sensors import (
        COOLDOWN_SECONDS,
        EXHAUSTED_COOLDOWN_SECONDS,
        MAX_ATTEMPTS,
        plan_shard_runs,
    )

    current = {"part_01": ("tata-1mg/partitions/part_01.json", "etag_v1")}
    cursor: dict = {}

    # Attempts 1..MAX_ATTEMPTS spaced by COOLDOWN_SECONDS
    t = 10_000.0
    for expected_attempt in range(1, MAX_ATTEMPTS + 1):
        reqs, cursor, exhausted = plan_shard_runs(
            current,
            loaded=lambda _pk: None,
            in_flight=lambda _pk: False,
            cursor=cursor,
            now=t,
        )
        assert len(reqs) == 1 and reqs[0][3] == expected_attempt
        assert exhausted == []
        if expected_attempt < MAX_ATTEMPTS:
            # Before fast cooldown expires -> nothing requested
            reqs_wait, cursor, exhausted_wait = plan_shard_runs(
                current,
                loaded=lambda _pk: None,
                in_flight=lambda _pk: False,
                cursor=cursor,
                now=t + COOLDOWN_SECONDS - 1,
            )
            assert reqs_wait == []
            assert exhausted_wait == []
            t += COOLDOWN_SECONDS

    # After MAX_ATTEMPTS runs and still not materialized -> emits newly_exhausted ONCE
    reqs_ex1, cursor, exhausted1 = plan_shard_runs(
        current,
        loaded=lambda _pk: None,
        in_flight=lambda _pk: False,
        cursor=cursor,
        now=t + 60,
    )
    assert reqs_ex1 == []
    assert exhausted1 == ["part_01"]
    assert cursor["part_01"]["exhausted_notified"] is True

    # Subsequent ticks before 6h recovery probe -> no duplicate alert, no run request
    reqs_ex2, cursor, exhausted2 = plan_shard_runs(
        current,
        loaded=lambda _pk: None,
        in_flight=lambda _pk: False,
        cursor=cursor,
        now=t + EXHAUSTED_COOLDOWN_SECONDS - 60,
    )
    assert reqs_ex2 == []
    assert exhausted2 == []

    # After 6h recovery probe interval -> schedules attempt MAX_ATTEMPTS + 1 automatically
    reqs_probe, cursor, exhausted3 = plan_shard_runs(
        current,
        loaded=lambda _pk: None,
        in_flight=lambda _pk: False,
        cursor=cursor,
        now=t + EXHAUSTED_COOLDOWN_SECONDS + 1,
    )
    assert len(reqs_probe) == 1 and reqs_probe[0][3] == MAX_ATTEMPTS + 1
    assert exhausted3 == []


def test_gold_automation_sensor_waits_for_all_10_partitions_and_no_failed_silver():
    from dagster import (
        AssetKey,
        AssetMaterialization,
        DagsterInstance,
        DefaultSensorStatus,
        evaluate_automation_conditions,
    )

    from pharma_pipeline.sensors import gold_automation_sensor

    assert gold_automation_sensor.name == "gold_automation_sensor"
    assert gold_automation_sensor.default_status == DefaultSensorStatus.RUNNING
    assert GOLD_AUTOMATION is not None

    silver_key = AssetKey("silver_postgres_medicines")
    with DagsterInstance.ephemeral() as instance:
        instance.report_runless_asset_event(AssetMaterialization(asset_key=silver_key, partition="part_01"))
        res_partial = evaluate_automation_conditions(defs=defs, instance=instance)
        assert res_partial.total_requested == 0

        for i in range(2, 11):
            instance.report_runless_asset_event(
                AssetMaterialization(asset_key=silver_key, partition=f"part_{i:02d}")
            )
        res_complete = evaluate_automation_conditions(defs=defs, instance=instance, cursor=res_partial.cursor)
        assert res_complete.get_num_requested(AssetKey("gold_medicines")) == 1
        assert res_complete.total_requested >= 1


def test_dagster_pools_and_run_coordinator_concurrency_config(monkeypatch, tmp_path):
    import shutil
    from pathlib import Path
    import yaml
    from dagster import DagsterInstance, DagsterRunStatus
    from dagster._config import validate_config
    from dagster._core.instance.config import PoolGranularity, dagster_instance_config_schema
    from dagster._daemon.run_coordinator.queued_run_coordinator_daemon import (
        GlobalOpConcurrencyLimitsCounter,
        TagConcurrencyLimitsCounter,
    )

    for k in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET_NAME", "DATABASE_URL"):
        monkeypatch.setenv(k, "dummy")
    monkeypatch.setenv("DAGSTER_DATABASE_URL", "postgresql://dagster:dagster@dagster-postgres:5432/dagster_db")

    assert bronze_mapped_urls.op.pool == BRONZE_POOL
    assert bronze_r2_partitions.op.pool == BRONZE_POOL
    assert silver_postgres_medicines.op.pool == POSTGRES_POOL
    assert gold_medicines.op.pool == POSTGRES_POOL
    assert gold_child_tables.op.pool == POSTGRES_POOL

    # Validate Docker Dagster instance config schema (PostgreSQL run/event storage + pool/tag/retry config)
    docker_cfg = yaml.safe_load(Path("dagster.docker.yaml").read_text(encoding="utf-8"))
    validation = validate_config(dagster_instance_config_schema(), docker_cfg)
    assert validation.success, validation.errors
    assert "postgres" in docker_cfg["storage"]

    # Proof that both run-tag concurrency limits (tick 1+) and pools serialize within-stage runs without blocking Bronze vs Silver
    shutil.copy("dagster.yaml", tmp_path / "dagster.yaml")
    with DagsterInstance.from_config(str(tmp_path)) as inst:
        cfg = inst.get_concurrency_config()
        assert cfg.pool_config.default_pool_limit == 1
        assert cfg.pool_config.pool_granularity == PoolGranularity.RUN
        assert cfg.run_queue_config.max_concurrent_runs == 2
        assert cfg.run_queue_config.should_block_op_concurrency_limited_runs is True

        # Untagged job run would NOT be blocked by tag_concurrency_limits alone
        untagged_job = defs.get_repository_def().get_implicit_global_asset_job_def()
        ur1 = inst.create_run_for_job(untagged_job, status=DagsterRunStatus.STARTED)
        ur2 = inst.create_run_for_job(untagged_job, status=DagsterRunStatus.NOT_STARTED)
        assert ur1.tags == {}
        assert TagConcurrencyLimitsCounter(cfg.run_queue_config.tag_concurrency_limits, [ur1]).is_blocked(ur2) is False

        # bronze_job carries BRONZE_POOL; silver_job and gold_job carry POSTGRES_POOL
        bronze_def = defs.resolve_job_def("bronze_job")
        silver_def = defs.resolve_job_def("silver_job")
        gold_def = defs.resolve_job_def("gold_job")
        expected_bronze_tags = {**RUN_RETRY_ONLY_ON_CRASH_TAGS, "dagster/concurrency_key": BRONZE_POOL}
        expected_pg_tags = {**RUN_RETRY_ONLY_ON_CRASH_TAGS, "dagster/concurrency_key": POSTGRES_POOL}
        assert bronze_def.tags == expected_bronze_tags
        assert silver_def.tags == expected_pg_tags
        assert gold_def.tags == expected_pg_tags

        b1 = inst.create_run_for_job(bronze_def, status=DagsterRunStatus.STARTED, tags=bronze_def.tags)
        b2 = inst.create_run_for_job(bronze_def, status=DagsterRunStatus.NOT_STARTED, tags=bronze_def.tags)
        r1 = inst.create_run_for_job(silver_def, status=DagsterRunStatus.STARTED, tags=silver_def.tags)
        r2 = inst.create_run_for_job(gold_def, status=DagsterRunStatus.NOT_STARTED, tags=gold_def.tags)
        # Same concurrency_key blocks (bronze vs bronze, silver vs gold); cross-pool (bronze vs silver) is NOT blocked
        assert TagConcurrencyLimitsCounter(cfg.run_queue_config.tag_concurrency_limits, [b1]).is_blocked(b2) is True
        assert TagConcurrencyLimitsCounter(cfg.run_queue_config.tag_concurrency_limits, [b1]).is_blocked(r2) is False
        assert TagConcurrencyLimitsCounter(cfg.run_queue_config.tag_concurrency_limits, [r1]).is_blocked(r2) is True

        # After pool initialization (tick 2+), GlobalOpConcurrencyLimitsCounter also blocks r2
        _ = GlobalOpConcurrencyLimitsCounter(
            inst,
            [r2],
            [],
            inst.event_log_storage.get_concurrency_keys(),
            inst.event_log_storage.get_pool_limits(),
            pool_granularity=cfg.pool_config.pool_granularity,
        )
        gc2 = GlobalOpConcurrencyLimitsCounter(
            inst,
            [r2],
            [],
            inst.event_log_storage.get_concurrency_keys(),
            inst.event_log_storage.get_pool_limits(),
            pool_granularity=cfg.pool_config.pool_granularity,
        )
        gc2.update_counters_with_launched_item(r1)
        assert gc2.is_blocked(r2) is True


def test_silver_partitions_use_distinct_dlt_pipelines_dirs(monkeypatch, tmp_path):
    from pathlib import Path

    for k in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET_NAME", "DATABASE_URL"):
        monkeypatch.setenv(k, "dummy")

    seen_dirs: dict[str, str] = {}

    def fake_run_dlt_silver(**kw):
        seen_dirs[Path(kw["input_path"]).stem] = kw["pipelines_dir"]
        return {
            "records_read": 5,
            "normalized": 5,
            "duplicates": 0,
            "conflicting_duplicates": 0,
            "unchanged": 0,
            "submitted": 5,
            "quarantined": 0,
            "quarantine_pruned": 0,
            "error_rate": 0.0,
            "dlt_normalized_rows": 5,
            "dlt_quarantine_rows": 0,
            "loads_ids": ["l1"],
            "errors": 0,
            "with_image": 0,
            "with_verified_image": 0,
            "with_mrp": 5,
            "dataset": "pharma",
            "source_key": str(kw["input_path"]),
            "source_etag": "",
        }

    silver_job = defs.resolve_job_def("silver_job")
    with patch("pharma_pipeline.assets.silver.run_dlt_silver", side_effect=fake_run_dlt_silver):
        for part in ("part_01", "part_02"):
            p = tmp_path / f"{part}.json"
            p.write_text("[]", encoding="utf-8")
            res = silver_job.execute_in_process(
                partition_key=part,
                run_config={
                    "ops": {
                        "silver_postgres_medicines": {
                            "config": {"use_r2_source": False, "json_path": str(p)}
                        }
                    }
                },
            )
            assert res.success is True

    assert seen_dirs["part_01"] != seen_dirs["part_02"]
    assert seen_dirs["part_01"].endswith("part_01")
    assert seen_dirs["part_02"].endswith("part_02")


def test_packaging_artifacts_and_env_example():
    from pathlib import Path
    import yaml

    compose = yaml.safe_load(Path("docker-compose.yml").read_text(encoding="utf-8"))
    assert {"postgres", "dagster-postgres", "dagster-webserver", "dagster-daemon"} <= set(compose["services"])
    assert Path("Dockerfile").exists()
    assert Path("dagster.docker.yaml").exists()
    assert Path("README.md").exists()

    env_ex = Path(".env.example").read_text(encoding="utf-8")
    for var in ("R2_ENDPOINT_URL", "R2_PUBLIC_BASE_URL", "DATABASE_URL", "DAGSTER_DATABASE_URL"):
        assert var in env_ex

    req_prod = Path("requirements.txt").read_text(encoding="utf-8")
    req_dev = Path("requirements-dev.txt").read_text(encoding="utf-8")
    assert "pytest" not in req_prod
    assert "dagster-postgres==" in req_prod
    assert "pytest==" in req_dev
    assert "moto" in req_dev


def test_silver_job_partition_execution_with_moto_r2(monkeypatch, tmp_path):
    import os
    from pathlib import Path

    import boto3
    import dlt
    from dagster import materialize
    from moto import mock_aws

    from pharma_pipeline.resources import PostgresResource, R2Resource
    from silver.dlt_loader import run_dlt_silver

    monkeypatch.setenv("R2_ACCOUNT_ID", "")
    monkeypatch.setenv("R2_ENDPOINT_URL", "")
    monkeypatch.setenv("S3_ENDPOINT_URL", "")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("R2_BUCKET_NAME", "pharma-r2-dagster-test")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    live_dsn = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    if live_dsn and "dummy" in live_dsn:
        live_dsn = None
    monkeypatch.setenv("DATABASE_URL", live_dsn or "postgresql://unused")

    sample_records = json.loads(Path("output/1mg_data.json").read_text(encoding="utf-8"))[:5]

    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="pharma-r2-dagster-test")
        s3.put_object(
            Bucket="pharma-r2-dagster-test",
            Key="tata-1mg/partitions/part_01.json",
            Body=json.dumps(sample_records),
            ContentType="application/json",
        )

        if live_dsn:
            import psycopg

            temp_schema = "test_silver_dagster_moto"
            with psycopg.connect(live_dsn) as conn:
                conn.execute(f"DROP SCHEMA IF EXISTS {temp_schema} CASCADE")
                conn.commit()
            try:
                res = materialize(
                    [silver_postgres_medicines],
                    partition_key="part_01",
                    resources={
                        "r2": R2Resource(
                            account_id="",
                            endpoint_url="",
                            access_key_id="test",
                            secret_access_key="test",
                            region="us-east-1",
                            bucket_name="pharma-r2-dagster-test",
                            prefix="tata-1mg",
                        ),
                        "postgres": PostgresResource(dsn=live_dsn, silver_schema=temp_schema),
                    },
                )
                assert res.success is True
                evals = res.get_asset_check_evaluations()
                assert len(evals) == 1 and evals[0].passed is True
                with psycopg.connect(live_dsn) as conn:
                    cnt = conn.execute(f"SELECT COUNT(*) FROM {temp_schema}.medicines").fetchone()[0]
                assert cnt == 5
            finally:
                with psycopg.connect(live_dsn) as conn:
                    conn.execute(f"DROP SCHEMA IF EXISTS {temp_schema} CASCADE")
                    conn.commit()
        else:
            out_bucket = (tmp_path / "dlt_out").as_uri()
            with patch(
                "pharma_pipeline.assets.silver.run_dlt_silver",
                side_effect=lambda **kw: run_dlt_silver(
                    s3_bucket=kw["s3_bucket"],
                    s3_key=kw["s3_key"],
                    s3_image_prefix=kw["s3_image_prefix"],
                    errors_path=tmp_path / "errs.jsonl",
                    destination=dlt.destinations.filesystem(bucket_url=out_bucket),
                    pipelines_dir=str(tmp_path / "dlt"),
                ),
            ):
                res = materialize(
                    [silver_postgres_medicines],
                    partition_key="part_01",
                    resources={
                        "r2": R2Resource(
                            account_id="",
                            endpoint_url="",
                            access_key_id="test",
                            secret_access_key="test",
                            region="us-east-1",
                            bucket_name="pharma-r2-dagster-test",
                            prefix="tata-1mg",
                        ),
                        "postgres": PostgresResource(dsn="postgresql://unused"),
                    },
                )
            assert res.success is True
            evals = res.get_asset_check_evaluations()
            assert len(evals) == 1 and evals[0].passed is True


def test_gold_job_succeeds_from_empty_gold_schema(monkeypatch, tmp_path):
    import os
    from pathlib import Path
    import psycopg
    from pharma_pipeline.resources import PostgresResource
    from silver.dlt_loader import run_dlt_silver

    live_dsn = os.getenv("TEST_DATABASE_URL") or os.getenv("DATABASE_URL")
    if not live_dsn or "dummy" in live_dsn:
        pytest.skip("Set TEST_DATABASE_URL or DATABASE_URL for live Postgres tests")

    silver_schema = "test_silver_empty_gold_job"
    gold_schema = "test_gold_empty_gold_job"
    sample_records = json.loads(Path("output/1mg_data.json").read_text(encoding="utf-8"))[:5]
    sample_json = tmp_path / "sample5.json"
    sample_json.write_text(json.dumps(sample_records), encoding="utf-8")

    with psycopg.connect(live_dsn) as conn:
        conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
        conn.commit()

    run_dlt_silver(
        input_path=sample_json,
        errors_path=tmp_path / "errs.jsonl",
        dataset_name=silver_schema,
        pg_dsn=live_dsn,
        pipelines_dir=str(tmp_path / "dlt"),
    )

    try:
        monkeypatch.setenv("DATABASE_URL", live_dsn)
        gold_job = defs.resolve_job_def("gold_job")
        res = gold_job.execute_in_process(
            resources={
                "postgres": PostgresResource(
                    dsn=live_dsn,
                    silver_schema=silver_schema,
                    gold_schema=gold_schema,
                    ensure_api_role=False,
                )
            }
        )
        assert res.success is True
        evals = {e.check_name: e for e in res.get_asset_check_evaluations()}
        assert evals["gold_quality_check"].passed is True
        assert evals["gold_child_quality_check"].passed is True
    finally:
        with psycopg.connect(live_dsn) as conn:
            conn.execute(f"DROP SCHEMA IF EXISTS {gold_schema} CASCADE; DROP SCHEMA IF EXISTS {silver_schema} CASCADE;")
            conn.commit()


def test_cli_partition_flags_and_legacy_shard_aliases(monkeypatch, tmp_path):
    import sys
    from pathlib import Path

    import boto3
    from moto import mock_aws

    from bronze import crawler, r2_upload

    captured: list[dict] = []

    async def _fake_run_mapped_crawl(**kwargs):
        captured.append(kwargs)

    monkeypatch.setattr(crawler, "run_mapped_crawl", _fake_run_mapped_crawl)

    # New --partition-index / --total-partitions flags default to output/partitions/
    monkeypatch.setattr(sys, "argv", ["bronze.crawler", "--partition-index", "2", "--total-partitions", "10"])
    crawler.main()
    assert captured[-1]["partition_index"] == 2
    assert captured[-1]["total_partitions"] == 10
    assert captured[-1]["output_path"] == Path("output/partitions/part_02.json")

    # Legacy --shard-index / --total-shards aliases still work identically
    monkeypatch.setattr(sys, "argv", ["bronze.crawler", "--shard-index", "3", "--total-shards", "10"])
    crawler.main()
    assert captured[-1]["partition_index"] == 3
    assert captured[-1]["total_partitions"] == 10
    assert captured[-1]["output_path"] == Path("output/partitions/part_03.json")

    # Legacy --shards-dir CLI alias on bronze.r2_upload uploads to <prefix>/partitions/
    parts_dir = tmp_path / "parts"
    parts_dir.mkdir()
    (parts_dir / "part_01.json").write_text("[]", encoding="utf-8")
    monkeypatch.setenv("R2_ACCOUNT_ID", "")
    monkeypatch.setenv("R2_ENDPOINT_URL", "")
    monkeypatch.setenv("S3_ENDPOINT_URL", "")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="cli-test-bucket")
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "bronze.r2_upload",
                "--bucket",
                "cli-test-bucket",
                "--prefix",
                "tata-1mg",
                "--shards-dir",
                str(parts_dir),
                "--images-dir",
                str(tmp_path / "no_imgs"),
                "--raw-dir",
                str(tmp_path / "no_raw"),
            ],
        )
        r2_upload.main()
        listed = [o["Key"] for o in s3.list_objects_v2(Bucket="cli-test-bucket").get("Contents", [])]
        assert listed == ["tata-1mg/partitions/part_01.json"]


def test_bronze_map_and_crawl_jobs_with_moto_r2_cycle_reset_and_captcha(monkeypatch, tmp_path):
    import boto3
    from dagster import Failure
    from moto import mock_aws

    from pharma_pipeline.resources import R2Resource

    monkeypatch.setenv("PHARMA_OUTPUT_DIR", str(tmp_path))
    monkeypatch.setenv("R2_ACCOUNT_ID", "")
    monkeypatch.setenv("R2_ENDPOINT_URL", "")
    monkeypatch.setenv("S3_ENDPOINT_URL", "")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("R2_BUCKET_NAME", "bronze-test-bucket")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("DATABASE_URL", "dummy")

    sample_urls = [
        "https://www.1mg.com/drugs/dolo-650-1",
        "https://www.1mg.com/drugs/calpol-500-2",
        "https://www.1mg.com/generics/paracetamol-1",
    ]

    async def fake_map_required_urls(**_kw):
        return sample_urls

    r2 = R2Resource(
        account_id="",
        endpoint_url="",
        access_key_id="test",
        secret_access_key="test",
        region="us-east-1",
        bucket_name="bronze-test-bucket",
        prefix="tata-1mg",
    )

    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="bronze-test-bucket")

        bronze_map_job = defs.resolve_job_def("bronze_map_job")
        with patch("pharma_pipeline.assets.bronze.map_required_urls", side_effect=fake_map_required_urls):
            map_res = bronze_map_job.execute_in_process(resources={"r2": r2})
        assert map_res.success is True

        manifest_local = tmp_path / "mapped_urls.json"
        assert manifest_local.exists()
        assert (tmp_path / "urls.txt").exists()
        manifest_data = json.loads(manifest_local.read_text(encoding="utf-8"))
        assert manifest_data["urls"] == sample_urls
        cycle_1 = manifest_data["cycle_id"]

        r2_manifest = json.loads(
            s3.get_object(Bucket="bronze-test-bucket", Key="tata-1mg/mapped_urls.json")["Body"].read().decode("utf-8")
        )
        assert r2_manifest["cycle_id"] == cycle_1
        r2_txt = s3.get_object(Bucket="bronze-test-bucket", Key="tata-1mg/urls.txt")["Body"].read().decode("utf-8")
        assert r2_txt.splitlines() == sample_urls

        # Crawl part_01 (uses cached manifest, writes partition JSON + image, uploads both to R2)
        seen_state_exists: list[bool] = []

        async def fake_run_mapped_crawl(**kw):
            from bronze.crawler import init_state_db

            state_db = kw["state_db"]
            seen_state_exists.append(state_db.exists())
            init_state_db(state_db).close()
            out_p = kw["output_path"]
            out_p.parent.mkdir(parents=True, exist_ok=True)
            out_p.write_text(json.dumps([{"medicine_id": "1mg_1", "medicineName": "Dolo"}]), encoding="utf-8")
            if kw["images_dir"] is not None:
                kw["images_dir"].mkdir(parents=True, exist_ok=True)
                (kw["images_dir"] / "1mg_1.jpg").write_bytes(b"img-bytes")
            return {"total_urls": 1, "pending_urls": 1, "ok": 1, "other": 0, "blocked_captcha": False}

        bronze_job = defs.resolve_job_def("bronze_job")
        with patch("pharma_pipeline.assets.bronze.run_mapped_crawl", side_effect=fake_run_mapped_crawl):
            crawl_res = bronze_job.execute_in_process(partition_key="part_01", resources={"r2": r2})
        assert crawl_res.success is True
        assert seen_state_exists == [False]

        listed_keys = {o["Key"] for o in s3.list_objects_v2(Bucket="bronze-test-bucket").get("Contents", [])}
        assert "tata-1mg/partitions/part_01.json" in listed_keys
        assert "tata-1mg/checkpoints/crawl_state_part_01.sqlite" in listed_keys
        assert "tata-1mg/images/1mg_1.jpg" in listed_keys

        # Retry within SAME cycle_id -> preserves SQLite checkpoint
        with patch("pharma_pipeline.assets.bronze.run_mapped_crawl", side_effect=fake_run_mapped_crawl):
            bronze_job.execute_in_process(partition_key="part_01", resources={"r2": r2})
        assert seen_state_exists[-1] is True

        # New cycle_id with default resume_existing=True -> STILL preserves SQLite checkpoint (no overwrite!)
        with patch("pharma_pipeline.assets.bronze.map_required_urls", side_effect=fake_map_required_urls):
            bronze_map_job.execute_in_process(resources={"r2": r2})
        with patch("pharma_pipeline.assets.bronze.run_mapped_crawl", side_effect=fake_run_mapped_crawl):
            bronze_job.execute_in_process(partition_key="part_01", resources={"r2": r2})
        assert seen_state_exists[-1] is True

        # Explicit reset_state=True -> resets SQLite checkpoint for fresh crawl
        with patch("pharma_pipeline.assets.bronze.run_mapped_crawl", side_effect=fake_run_mapped_crawl):
            bronze_job.execute_in_process(
                partition_key="part_01",
                resources={"r2": r2},
                run_config={"ops": {"bronze_r2_partitions": {"config": {"reset_state": True}}}},
            )
        assert seen_state_exists[-1] is False

        # Anti-bot / CAPTCHA stop mid-crawl -> uploads SQLite checkpoint + partial new records before Failing
        async def fake_captcha_partial(**kw):
            out_p = kw["output_path"]
            out_p.write_text(
                json.dumps(
                    [
                        {"medicine_id": "1mg_1", "medicineName": "Dolo", "source_url": "https://www.1mg.com/drugs/dolo-650-1"},
                        {"medicine_id": "1mg_2", "medicineName": "Calpol", "source_url": "https://www.1mg.com/drugs/calpol-500-2"},
                    ]
                ),
                encoding="utf-8",
            )
            return {"total_urls": 2, "pending_urls": 2, "ok": 1, "other": 1, "blocked_captcha": True}

        with patch("pharma_pipeline.assets.bronze.run_mapped_crawl", side_effect=fake_captcha_partial):
            with pytest.raises(Failure) as exc_info:
                bronze_job.execute_in_process(partition_key="part_01", resources={"r2": r2})
        assert exc_info.value.allow_retries is False
        partial_r2 = json.loads(
            s3.get_object(Bucket="bronze-test-bucket", Key="tata-1mg/partitions/part_01.json")["Body"].read().decode("utf-8")
        )
        assert [r["medicine_id"] for r in partial_r2] == ["1mg_1", "1mg_2"]


def test_bronze_restores_existing_r2_partition_and_appends_without_overwriting(monkeypatch, tmp_path):
    """If local output/ is wiped or on another worker, existing R2 data is restored and appended, never overwritten."""
    import boto3
    from moto import mock_aws

    from bronze.crawler import CombinedWriter, filter_pending_urls, init_state_db
    from pharma_pipeline.resources import R2Resource

    monkeypatch.setenv("PHARMA_OUTPUT_DIR", str(tmp_path))
    for k in ("R2_ACCOUNT_ID", "R2_ENDPOINT_URL", "S3_ENDPOINT_URL"):
        monkeypatch.setenv(k, "")
    for k in ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(k, "test")
    monkeypatch.setenv("R2_BUCKET_NAME", "bronze-test-bucket")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("DATABASE_URL", "dummy")

    existing_record = {
        "medicine_id": "1mg_100",
        "medicineName": "Existing Gold Drug",
        "source_url": "https://www.1mg.com/drugs/existing-100",
    }
    new_url = "https://www.1mg.com/drugs/new-added-200"

    r2 = R2Resource(
        account_id="",
        endpoint_url="",
        access_key_id="test",
        secret_access_key="test",
        region="us-east-1",
        bucket_name="bronze-test-bucket",
        prefix="tata-1mg",
    )

    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="bronze-test-bucket")
        s3.put_object(
            Bucket="bronze-test-bucket",
            Key="tata-1mg/mapped_urls.json",
            Body=json.dumps({"cycle_id": "c_new", "urls": [existing_record["source_url"], new_url]}).encode("utf-8"),
        )
        s3.put_object(
            Bucket="bronze-test-bucket",
            Key="tata-1mg/partitions/part_01.json",
            Body=json.dumps([existing_record]).encode("utf-8"),
        )

        seen_pending: list[list[str]] = []

        async def fake_append_crawl(**kw):
            conn = init_state_db(kw["state_db"])
            try:
                pending = filter_pending_urls(kw["urls"], conn, kw["limit"])
            finally:
                conn.close()
            seen_pending.append(pending)
            w = CombinedWriter(kw["output_path"], fmt="json")
            try:
                for u in pending:
                    w.write({"medicine_id": "1mg_200", "medicineName": "New Added Drug", "source_url": u})
            finally:
                w.close()
            return {"total_urls": len(kw["urls"]), "pending_urls": len(pending), "ok": len(pending), "other": 0, "blocked_captcha": False}

        bronze_job = defs.resolve_job_def("bronze_job")
        with patch("pharma_pipeline.assets.bronze.run_mapped_crawl", side_effect=fake_append_crawl):
            res = bronze_job.execute_in_process(partition_key="part_01", resources={"r2": r2})
        assert res.success is True
        # Existing R2 URL was seeded as 'ok' and skipped; only the new URL was crawled
        assert seen_pending == [[new_url]]

        final_r2 = json.loads(
            s3.get_object(Bucket="bronze-test-bucket", Key="tata-1mg/partitions/part_01.json")["Body"].read().decode("utf-8")
        )
        assert [r["medicine_id"] for r in final_r2] == ["1mg_100", "1mg_200"]


def test_bronze_schedule_and_automation_sensor_trigger_all_10_partitions():
    from dagster import (
        AssetKey,
        AssetMaterialization,
        DagsterInstance,
        DefaultScheduleStatus,
        DefaultSensorStatus,
        RunRequest,
        build_schedule_context,
        evaluate_automation_conditions,
    )

    from pharma_pipeline.schedules import bronze_crawl_schedule
    from pharma_pipeline.sensors import bronze_automation_sensor

    assert bronze_crawl_schedule.name == "bronze_crawl_schedule"
    assert bronze_crawl_schedule.cron_schedule == "0 2 * * 0"
    assert bronze_crawl_schedule.execution_timezone == "Asia/Kolkata"
    assert bronze_crawl_schedule.default_status == DefaultScheduleStatus.RUNNING

    req = bronze_crawl_schedule.evaluate_tick(build_schedule_context()).run_requests
    assert len(req) == 1 and isinstance(req[0], RunRequest)

    assert bronze_automation_sensor.name == "bronze_automation_sensor"
    assert bronze_automation_sensor.default_status == DefaultSensorStatus.RUNNING

    with DagsterInstance.ephemeral() as instance:
        base = evaluate_automation_conditions(defs=defs, instance=instance)
        assert base.get_num_requested(AssetKey("bronze_r2_partitions")) == 0

        instance.report_runless_asset_event(AssetMaterialization(asset_key=AssetKey("bronze_mapped_urls")))
        triggered = evaluate_automation_conditions(defs=defs, instance=instance, cursor=base.cursor)
        assert triggered.get_requested_partitions(AssetKey("bronze_r2_partitions")) == {
            f"part_{i:02d}" for i in range(1, 11)
        }


def test_split_s3_json_to_partitions_triggers_r2_shards_sensor(monkeypatch):
    from pathlib import Path

    import boto3
    from dagster import DagsterInstance, build_sensor_context
    from moto import mock_aws

    from bronze.r2_upload import split_s3_json_to_partitions
    from pharma_pipeline.resources import R2Resource
    from pharma_pipeline.sensors import r2_shards_sensor

    monkeypatch.setenv("R2_ACCOUNT_ID", "")
    monkeypatch.setenv("R2_ENDPOINT_URL", "")
    monkeypatch.setenv("S3_ENDPOINT_URL", "")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")

    sample_records = json.loads(Path("output/1mg_data.json").read_text(encoding="utf-8"))[:25]
    with mock_aws(), DagsterInstance.ephemeral() as instance:
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="1mg-scrape-bronze")
        s3.put_object(
            Bucket="1mg-scrape-bronze",
            Key="1mg/1mg_data.json",
            Body=json.dumps(sample_records).encode("utf-8"),
        )

        res = split_s3_json_to_partitions("1mg-scrape-bronze", "1mg/1mg_data.json", prefix="1mg", s3_client=s3)
        assert res["records_split"] == 25
        assert len(res["partition_keys"]) == 10
        assert all(k.endswith(".json") for k in res["partition_keys"])

        r2 = R2Resource(
            account_id="",
            endpoint_url="",
            access_key_id="test",
            secret_access_key="test",
            region="us-east-1",
            bucket_name="1mg-scrape-bronze",
            prefix="1mg",
        )
        sensor_res = r2_shards_sensor(build_sensor_context(instance=instance, resources={"r2": r2}))
        assert [r.partition_key for r in sensor_res.run_requests] == [f"part_{i:02d}" for i in range(1, 11)]


def test_urls_txt_sensor_triggers_on_new_urls_and_prevents_self_loop(monkeypatch, tmp_path):
    import boto3
    from dagster import DagsterInstance, DefaultSensorStatus, build_sensor_context
    from moto import mock_aws

    from pharma_pipeline.resources import R2Resource
    from pharma_pipeline.sensors import urls_txt_sensor

    monkeypatch.setenv("PHARMA_OUTPUT_DIR", str(tmp_path))
    for k in ("R2_ACCOUNT_ID", "R2_ENDPOINT_URL", "S3_ENDPOINT_URL"):
        monkeypatch.setenv(k, "")
    for k in ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(k, "test")
    monkeypatch.setenv("R2_BUCKET_NAME", "bronze-test-bucket")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("DATABASE_URL", "dummy")

    assert urls_txt_sensor.default_status == DefaultSensorStatus.RUNNING

    r2 = R2Resource(
        account_id="",
        endpoint_url="",
        access_key_id="test",
        secret_access_key="test",
        region="us-east-1",
        bucket_name="bronze-test-bucket",
        prefix="tata-1mg",
    )

    with mock_aws(), DagsterInstance.ephemeral() as instance:
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="bronze-test-bucket")

        # 1. User or colleague writes URLs into local output/urls.txt -> sensor triggers bronze_map_job (scan_live=False)
        urls_file = tmp_path / "urls.txt"
        urls_file.write_text(
            "# comment line\nhttps://www.1mg.com/drugs/dolo-650-74467\nhttps://www.1mg.com/invalid/page\n",
            encoding="utf-8",
        )
        res1 = urls_txt_sensor(build_sensor_context(instance=instance, resources={"r2": r2}))
        assert len(res1.run_requests) == 1
        cfg = res1.run_requests[0].run_config["ops"]["bronze_mapped_urls"]["config"]
        assert cfg == {"scan_live": False, "read_urls_file": True, "merge_existing_manifest": True}

        # Execute bronze_map_job -> updates mapped_urls.json, urls.txt (both local + R2), and records urls_sha256
        bronze_map_job = defs.resolve_job_def("bronze_map_job")
        exec_res = bronze_map_job.execute_in_process(
            instance=instance,
            resources={"r2": r2},
            run_config=res1.run_requests[0].run_config,
        )
        assert exec_res.success is True

        # 2. Next sensor tick with same URLs -> does NOT re-trigger (no self-loop)
        res2 = urls_txt_sensor(build_sensor_context(instance=instance, cursor=res1.cursor, resources={"r2": r2}))
        assert len(res2.run_requests) == 0

        # 3. Colleague uploads a new URL into R2 tata-1mg/urls.txt -> sensor detects new ETag + triggers again
        s3.put_object(
            Bucket="bronze-test-bucket",
            Key="tata-1mg/urls.txt",
            Body=b"https://www.1mg.com/drugs/dolo-650-74467\nhttps://www.1mg.com/drugs/calpol-500-2\n",
        )
        res3 = urls_txt_sensor(build_sensor_context(instance=instance, cursor=res2.cursor, resources={"r2": r2}))
        assert len(res3.run_requests) == 1
