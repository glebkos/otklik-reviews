"""Проверки сценария отказов без Docker и сетевых соединений."""
import json
from unittest.mock import Mock, call

import pytest
from pymongo.errors import OperationFailure

from scripts import replica, replica_probe, seed

HOSTS = ["mongo:27017", "mongo2:27017", "mongo3:27017"]


def config(hosts):
    return {"_id": "rs0", "members": [{"_id": i, "host": host} for i, host in enumerate(hosts)]}


def member(hosts=None):
    node = Mock()
    if hosts is None:
        node.admin.command.side_effect = [OperationFailure("NotYetInitialized", 94), {}]
    else:
        node.admin.command.side_effect = [{}, {"config": config(hosts)}]
    return node


@pytest.mark.parametrize("hosts", [HOSTS[:1], HOSTS])
def test_initialize_clean_set_once(hosts):
    nodes = [member() for _ in hosts]
    seed.initialize(nodes, hosts)
    nodes[0].admin.command.assert_called_with("replSetInitiate", config(hosts))
    for node in nodes[1:]:
        node.admin.command.assert_called_once_with("replSetGetStatus")


def test_lost_first_volume_does_not_trigger_new_set():
    nodes = [member(), member(HOSTS), member(HOSTS)]
    seed.initialize(nodes, HOSTS)
    nodes[0].admin.command.assert_called_once_with("replSetGetStatus")
    for node in nodes[1:]:
        assert node.admin.command.call_args_list == [call("replSetGetStatus"), call("replSetGetConfig")]


def test_reject_incompatible_membership():
    nodes = [member(HOSTS[:1]), member(), member()]
    with pytest.raises(RuntimeError):
        seed.initialize(nodes, HOSTS)
    assert nodes[0].admin.command.call_count == 2


def test_local_copy_requires_matching_ids_ratings_and_counters():
    node = Mock()
    store = node.get_database.return_value
    product = {"review_count": 2, "rating_sum": 6}
    store.products.find_one.return_value = product
    store.reviews.find.return_value = [{"_id": "a", "rating": 5}, {"_id": "b", "rating": 1}]
    expected = {"a": 5, "b": 1}
    assert replica_probe.compare(node, "p", expected)
    assert not replica_probe.compare(node, "p", {"a": 1, "b": 5})
    assert not replica_probe.compare(node, "p", {"a": 5, "c": 1})
    for field in ("review_count", "rating_sum"):
        store.products.find_one.return_value = product | {field: 0}
        assert not replica_probe.compare(node, "p", expected)


def test_run_restores_stopped_members_and_preserves_last_success(monkeypatch, tmp_path):
    output = tmp_path / "mongo-failure.json"
    output.write_text('{"passed": true}', encoding="utf-8")
    compose, inspect = Mock(return_value="container status"), Mock()
    monkeypatch.setattr(replica, "OUT", output)
    monkeypatch.setattr(replica, "compose", compose)
    monkeypatch.setattr(replica, "inspect", inspect)
    monkeypatch.setattr(replica, "running", lambda: set(replica.MEMBERS))
    experiment = replica.Experiment(8095)

    def interrupted():
        experiment.stop("mongo3")
        experiment.stop("mongo")
        raise TimeoutError("probe failed")

    monkeypatch.setattr(experiment, "scenario", interrupted)
    with pytest.raises(TimeoutError, match="probe failed"):
        experiment.run()
    compose.assert_called_with("start", "mongo", "mongo3")
    inspect.assert_called_once_with(replica.MEMBERS)
    assert json.loads(output.read_text(encoding="utf-8")) == {"passed": True}
    failure = json.loads(output.with_suffix(".failed.json").read_text(encoding="utf-8"))
    assert failure["passed"] is False and "probe failed" in failure["error"]


def test_status_requires_three_voting_data_members():
    node = Mock()
    cfg = config(HOSTS)
    node.admin.command.return_value = {"config": cfg}
    assert replica_probe.configuration(node) == {"name": "rs0", "votes": dict.fromkeys(HOSTS, 1)}
    node.admin.command.assert_called_with("replSetGetConfig")
    cfg["members"][2]["arbiterOnly"] = True
    with pytest.raises(RuntimeError):
        replica_probe.configuration(node)


def test_wait_for_compose_to_reflect_stop(monkeypatch):
    run = replica.Experiment(8095)
    run.stopped.add("mongo2")
    ps = Mock(side_effect=[set(replica.MEMBERS), {"mongo", "mongo3", "api1"}])
    monkeypatch.setattr(replica, "running", ps)
    monkeypatch.setattr(replica, "sleep", lambda seconds: None)
    assert run.members() == ["mongo", "mongo3"]
    assert "container_mismatch" not in run.log


def test_failure_records_unexpected_members_without_stopping_more(monkeypatch, tmp_path):
    output = tmp_path / "mongo-failure.json"
    monkeypatch.setattr(replica, "OUT", output)
    monkeypatch.setattr(replica, "running", lambda: {"mongo", "api1"})
    compose = Mock(return_value="mongo running")
    monkeypatch.setattr(replica, "compose", compose)
    run = replica.Experiment(8095)
    monkeypatch.setattr(run, "scenario", lambda: run.members(timeout=0))
    with pytest.raises(RuntimeError, match="состав MongoDB"):
        run.run()
    failure = json.loads(output.with_suffix(".failed.json").read_text())
    assert failure["container_mismatch"] == {
        "expected": list(replica.MEMBERS), "running": ["mongo"], "stopped_by_script": []}
    assert failure["containers"] == "mongo running"
    compose.assert_called_once_with("ps", "-a", capture=True, timeout=10)


def test_newer_failed_run_is_visible_next_to_success(tmp_path, monkeypatch, capsys):
    from scripts import results

    local = tmp_path / "local"
    local.mkdir()
    monkeypatch.setattr(results, "folder", tmp_path)
    monkeypatch.setattr("sys.argv", ["results.py", "local"])
    success = {"started_utc": "2026-12-26T10:00:00+00:00", "stages": [], "passed": True,
               "primary_change": {"old": "mongo", "new": "mongo2", "stop_to_detection_s": 10},
               "confirmed": {}, "indexed": {}}
    (local / "mongo-failure.json").write_text(json.dumps(success))
    failure = {"started_utc": "2026-12-27T10:00:00+00:00", "error": "test-failure"}
    (local / "mongo-failure.failed.json").write_text(json.dumps(failure))
    results.main()
    text = capsys.readouterr().out
    assert text.index("test-failure") < text.index(success["started_utc"])
    success["started_utc"] = "2026-12-28T10:00:00+00:00"
    (local / "mongo-failure.json").write_text(json.dumps(success))
    results.main()
    assert "test-failure" not in capsys.readouterr().out
