"""Checks the SQL that the deploy script generates."""

import pytest

import deploy


def statements(*extra, bundle_exists=False):
    """Run the deploy against a recorder in place of a Snowflake connection."""
    seen = []

    def run(sql):
        seen.append(sql)
        if sql.startswith("SHOW CODE BUNDLES") and bundle_exists:
            return [{"name": deploy.NOTEBOOK.bundle}]
        return []

    deploy.deploy(run, deploy.parse_args(["--warehouse", "my_wh", *extra]))
    return seen


def test_first_deploy_creates_then_runs():
    sql = statements()
    assert sum(s.startswith("PUT ") for s in sql) == 3
    create = next(i for i, s in enumerate(sql) if s.startswith("CREATE CODE BUNDLE"))
    execute = next(i for i, s in enumerate(sql) if s.startswith("EXECUTE CODE BUNDLE"))
    assert create < execute


def test_runs_as_the_project_role_from_the_first_statement():
    assert statements()[0] == "USE ROLE RW_FR"


def test_uses_the_existing_database_and_warehouse():
    sql = statements() + statements("--job", "--schedule", "0 6 * * * Europe/London")
    assert not any(
        s.startswith(("CREATE DATABASE", "CREATE SCHEMA", "CREATE WAREHOUSE")) for s in sql
    )


def test_redeploy_adds_a_version():
    sql = statements(bundle_exists=True)
    assert any("ADD VERSION FROM" in s for s in sql)
    assert not any(s.startswith("CREATE CODE BUNDLE") for s in sql)


def test_no_run_with_schedule_only_creates_the_task():
    sql = statements("--no-run", "--schedule", "0 6 * * * Europe/London")
    assert not any(s.startswith("EXECUTE") for s in sql)
    assert sql[-1].endswith("RESUME")


def test_spec_is_fully_rendered():
    spec = deploy.render_spec(deploy.parse_args(["--warehouse", "my_wh"]), "@s/v1")
    assert "query_warehouse: MY_WH" in spec
    assert "${" not in spec


def test_job_spec_runs_on_the_warehouse_and_finds_the_module():
    spec = deploy.render_spec(deploy.parse_args(["--warehouse", "my_wh", "--job"]), "@s/v1")
    assert "compute_type: warehouse" in spec
    assert "compute_pool" not in spec
    for module in deploy.JOB.modules:
        assert f"'@s/v1/{module.name}'" in spec
    assert "${" not in spec


def test_job_deploys_its_own_bundle_and_task():
    sql = statements(
        "--job", "--schedule", "0 6 * * * Europe/London", "--error-integration", "my_alerts"
    )
    assert any(
        s.startswith("CREATE CODE BUNDLE TPCH_DEMO.PYSPARK.TPCH_REVENUE_JOB FROM") for s in sql
    )
    uploads = [s for s in sql if s.startswith("PUT ")]
    for name in ("main.py", "code_bundle.yml", *(m.name for m in deploy.JOB.modules)):
        assert sum(f"/{name}'" in s for s in uploads) == 1
    task = next(s for s in sql if s.startswith("CREATE OR REPLACE TASK"))
    assert "TPCH_REVENUE_JOB_TASK" in task
    assert "ENTRYPOINT = 'main.py'" in task
    assert "ERROR_INTEGRATION = MY_ALERTS" in task
    assert "SUSPEND_TASK_AFTER_NUM_FAILURES = 3" in task


def test_environment_sets_defaults_and_options_override(monkeypatch):
    monkeypatch.setenv("SNOWFLAKE_WAREHOUSE", "env_wh")
    monkeypatch.setenv("SNOWFLAKE_ROLE", "")
    args = deploy.parse_args([])
    assert (args.warehouse, args.role) == ("ENV_WH", "RW_FR")
    assert deploy.parse_args(["--warehouse", "cli_wh"]).warehouse == "CLI_WH"


@pytest.mark.parametrize("bad", ["wh; DROP TABLE x", "a'b", ""])
def test_unsafe_identifiers_are_rejected(bad):
    with pytest.raises(SystemExit):
        deploy.parse_args(["--warehouse", bad])
