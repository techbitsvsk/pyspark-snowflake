import deploy
import pytest


def statements(*extra, bundle_exists=False):
    """Run the deploy against a recorder in place of a Snowflake connection."""
    seen = []

    def run(sql):
        seen.append(sql)
        if sql.startswith("SHOW CODE BUNDLES") and bundle_exists:
            return [{"name": deploy.BUNDLE_NAME}]
        return []

    deploy.deploy(run, deploy.parse_args(["--warehouse", "my_wh", *extra]))
    return seen


def test_first_deploy_creates_then_runs():
    sql = statements()
    assert sum(s.startswith("PUT ") for s in sql) == 3
    create = next(i for i, s in enumerate(sql) if s.startswith("CREATE CODE BUNDLE"))
    execute = next(i for i, s in enumerate(sql) if s.startswith("EXECUTE CODE BUNDLE"))
    assert create < execute


def test_redeploy_adds_a_version():
    sql = statements(bundle_exists=True)
    assert any("ADD VERSION FROM" in s for s in sql)
    assert not any(s.startswith("CREATE CODE BUNDLE") for s in sql)


def test_no_run_with_schedule_only_creates_the_task():
    sql = statements("--no-run", "--schedule", "0 6 * * * Europe/London")
    assert not any(s.startswith("EXECUTE") for s in sql)
    assert sql[-1].endswith("RESUME")


def test_spec_is_fully_rendered():
    spec = deploy.render_spec(deploy.parse_args(["--warehouse", "my_wh"]))
    assert "query_warehouse: MY_WH" in spec
    assert "${" not in spec


@pytest.mark.parametrize("bad", ["wh; DROP TABLE x", "a'b", ""])
def test_unsafe_identifiers_are_rejected(bad):
    with pytest.raises(SystemExit):
        deploy.parse_args(["--warehouse", bad])
