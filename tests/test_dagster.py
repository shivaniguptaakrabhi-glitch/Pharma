"""Dagster definition sanity tests: silver/gold, static partitions, inline check, 2 jobs."""

import json
from unittest.mock import patch

import pytest
from dagster import StaticPartitionsDefinition

from pharma_pipeline import defs
from pharma_pipeline.assets.gold import (
    gold_child_quality_check,
    gold_child_tables,
    gold_medicines,
    gold_quality_check,
)
from pharma_pipeline.assets.silver import SILVER_PARTITIONS, silver_postgres_medicines


def test_dagster_defs_structure():
    graph = defs.resolve_asset_graph()
    asset_keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    assert asset_keys == {
        "silver_postgres_medicines",
        "gold_medicines",
        "gold_child_tables",
    }

    assert isinstance(SILVER_PARTITIONS, StaticPartitionsDefinition)
    assert SILVER_PARTITIONS.get_partition_keys() == [f"part_{i:02d}" for i in range(1, 11)]
    assert silver_postgres_medicines.partitions_def == SILVER_PARTITIONS
    assert gold_medicines.partitions_def is None
    assert gold_child_tables.partitions_def is None

    # Blocking asset checks stop downstream execution on failure
    assert next(iter(silver_postgres_medicines.check_specs)).blocking is True
    assert next(iter(gold_quality_check.check_specs)).blocking is True
    assert next(iter(gold_child_quality_check.check_specs)).blocking is True

    # Only 2 jobs, no schedules, 2 event-driven sensors (R2 partitions -> silver, silver complete -> gold)
    silver_job = defs.resolve_job_def("silver_job")
    gold_job = defs.resolve_job_def("gold_job")
    assert silver_job.partitions_def == SILVER_PARTITIONS
    assert gold_job.partitions_def is None
    assert len(defs.jobs) == 2
    assert not (defs.schedules or [])
    assert {s.name for s in (defs.sensors or [])} == {"r2_partitions_sensor", "silver_to_gold_sensor"}


def test_silver_job_single_partition_in_process_pass_and_high_error_fail(monkeypatch, tmp_path, caplog):
    import logging
    caplog.set_level(logging.INFO)
    for k in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET_NAME", "DATABASE_URL"):
        monkeypatch.setenv(k, "dummy")

    part_file = tmp_path / "part_01.json"
    part_file.write_text(json.dumps([{"medicine_id": "1mg_1", "medicineName": "Dolo"}]), encoding="utf-8")

    ok_stats = {
        "normalized": 20,
        "unchanged": 0,
        "submitted": 20,
        "quarantined": 0,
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

    # >5% bad records (2 errors out of 20 total = 10%) -> check fails
    bad_stats = dict(ok_stats, normalized=18, errors=2, quarantined=2)
    with patch("pharma_pipeline.assets.silver.run_dlt_silver", return_value=bad_stats):
        res_bad = silver_job.execute_in_process(
            partition_key="part_01",
            run_config={"ops": {"silver_postgres_medicines": {"config": {"use_r2_source": False, "json_path": str(part_file)}}}},
            raise_on_error=False,
        )
    assert any(r.levelno == logging.WARNING and "quarantined 2" in r.message for r in caplog.records)
    evals_bad = res_bad.get_asset_check_evaluations()
    assert len(evals_bad) == 1
    assert evals_bad[0].passed is False
    assert evals_bad[0].metadata["error_rate"].value == 0.1


def test_r2_upload_partitions_dir_and_r2_partitions_sensor_with_legacy_fallback(monkeypatch, tmp_path):
    import boto3
    from dagster import RunRequest, SkipReason, build_sensor_context
    from moto import mock_aws

    from bronze.r2_upload import upload_partitions_to_s3
    from pharma_pipeline.resources import R2Resource
    from pharma_pipeline.sensors import r2_partitions_sensor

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

    with mock_aws():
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
        ctx = build_sensor_context(resources={"r2": r2})
        reqs1 = list(r2_partitions_sensor(ctx))
        assert all(isinstance(r, RunRequest) for r in reqs1)
        assert [r.partition_key for r in reqs1] == ["part_01", "part_02", "part_03"]
        # part_03 resolved via legacy shards/ passes explicit r2_json_key override
        assert not reqs1[0].run_config
        assert reqs1[2].run_config["ops"]["silver_postgres_medicines"]["config"]["r2_json_key"] == "tata-1mg/shards/part_03.json"

        # Unchanged ETags -> SkipReason
        ctx2 = build_sensor_context(cursor=ctx.cursor, resources={"r2": r2})
        res2 = r2_partitions_sensor(ctx2)
        assert isinstance(res2, SkipReason)

        # Modify part_01 -> new ETag triggers only part_01
        s3.put_object(
            Bucket="pharma-test-bucket",
            Key="tata-1mg/partitions/part_01.json",
            Body=json.dumps([{"medicine_id": "1mg_1"}, {"medicine_id": "1mg_4"}]),
        )
        ctx3 = build_sensor_context(cursor=ctx2.cursor, resources={"r2": r2})
        reqs3 = list(r2_partitions_sensor(ctx3))
        assert [r.partition_key for r in reqs3] == ["part_01"]


def test_silver_to_gold_sensor_waits_for_all_10_partitions_then_triggers_gold():
    from dagster import (
        AssetKey,
        AssetMaterialization,
        DagsterInstance,
        DagsterRunStatus,
        RunRequest,
        SkipReason,
        build_multi_asset_sensor_context,
    )

    from pharma_pipeline.sensors import silver_to_gold_sensor

    with DagsterInstance.ephemeral() as instance:
        asset_key = AssetKey("silver_postgres_medicines")
        instance.report_runless_asset_event(AssetMaterialization(asset_key=asset_key, partition="part_01"))

        ctx1 = build_multi_asset_sensor_context(
            monitored_assets=[asset_key],
            instance=instance,
            repository_def=defs.get_repository_def(),
        )
        res1 = silver_to_gold_sensor(ctx1)
        assert isinstance(res1, SkipReason)

        for i in range(2, 11):
            instance.report_runless_asset_event(
                AssetMaterialization(asset_key=asset_key, partition=f"part_{i:02d}")
            )

        # Even if all 10 partitions are materialized, wait while another silver_job run is active
        silver_job_def = defs.resolve_job_def("silver_job")
        active_run = instance.create_run_for_job(silver_job_def, status=DagsterRunStatus.STARTED)
        ctx_busy = build_multi_asset_sensor_context(
            monitored_assets=[asset_key],
            instance=instance,
            cursor=ctx1.cursor,
            repository_def=defs.get_repository_def(),
        )
        assert isinstance(silver_to_gold_sensor(ctx_busy), SkipReason)

        # Once the active silver_job finishes, trigger gold_job once with confirm_silver_complete=True
        from dagster._core.events import DagsterEvent, DagsterEventType

        instance.handle_run_event(
            active_run.run_id,
            DagsterEvent(DagsterEventType.PIPELINE_SUCCESS.value, "silver_job"),
        )
        ctx2 = build_multi_asset_sensor_context(
            monitored_assets=[asset_key],
            instance=instance,
            cursor=ctx_busy.cursor,
            repository_def=defs.get_repository_def(),
        )
        res2 = silver_to_gold_sensor(ctx2)
        assert isinstance(res2, RunRequest)
        assert res2.run_key.startswith("gold_after_silver_")
        assert res2.run_config["ops"]["gold_medicines"]["config"]["confirm_silver_complete"] is True

        ctx3 = build_multi_asset_sensor_context(
            monitored_assets=[asset_key],
            instance=instance,
            cursor=ctx2.cursor,
            repository_def=defs.get_repository_def(),
        )
        res3 = silver_to_gold_sensor(ctx3)
        assert isinstance(res3, SkipReason)


def test_dagster_pools_and_run_coordinator_concurrency_config(monkeypatch, tmp_path):
    import shutil
    from pathlib import Path
    from dagster import AssetSelection, DagsterInstance, DagsterRunStatus, define_asset_job
    from dagster._core.instance.config import PoolGranularity
    from dagster._daemon.run_coordinator.queued_run_coordinator_daemon import (
        GlobalOpConcurrencyLimitsCounter,
        TagConcurrencyLimitsCounter,
    )

    for k in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET_NAME", "DATABASE_URL"):
        monkeypatch.setenv(k, "dummy")

    assert silver_postgres_medicines.op.pool == "silver_postgres"
    assert gold_medicines.op.pool == "gold_postgres"
    assert gold_child_tables.op.pool == "gold_postgres"

    # Proof that both run-tag concurrency limits (tick 1+) and pools (tick 2+) serialize silver_job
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

        # Serialized silver_job carries dagster/concurrency_key run tag AND asset pool
        job_def = defs.resolve_job_def("silver_job")
        assert job_def.tags == {"dagster/concurrency_key": "silver_postgres"}
        r1 = inst.create_run_for_job(job_def, status=DagsterRunStatus.STARTED, tags=job_def.tags)
        r2 = inst.create_run_for_job(job_def, status=DagsterRunStatus.NOT_STARTED, tags=job_def.tags)
        assert r1.tags.get("dagster/concurrency_key") == "silver_postgres"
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
            "normalized": 5,
            "unchanged": 0,
            "submitted": 5,
            "quarantined": 0,
            "dlt_normalized_rows": 5,
            "dlt_quarantine_rows": 0,
            "errors": 0,
            "with_image": 0,
            "with_verified_image": 0,
            "with_mrp": 5,
            "dataset": "pharma",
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
    assert {"postgres", "dagster-webserver", "dagster-daemon"} <= set(compose["services"])
    assert Path("Dockerfile").exists()
    assert Path("README.md").exists()

    env_ex = Path(".env.example").read_text(encoding="utf-8")
    for var in ("R2_ENDPOINT_URL", "R2_PUBLIC_BASE_URL", "DATABASE_URL"):
        assert var in env_ex

    req_prod = Path("requirements.txt").read_text(encoding="utf-8")
    req_dev = Path("requirements-dev.txt").read_text(encoding="utf-8")
    assert "pytest" not in req_prod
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
