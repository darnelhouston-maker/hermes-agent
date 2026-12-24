"""Current and older diagnostic reports retain the same no-action contract."""
import json
from types import SimpleNamespace
from unittest.mock import Mock

from hermes_cli import computer_use_readiness_canary as canary


def test_native_doctor_report_gets_a_read_only_session_handshake(monkeypatch, capsys):
    from hermes_cli.subcommands import computer_use
    def doctor(args):
        assert args.json and args.session_ready
        print(json.dumps({"overall": "ok", "driver_version": "fixture"}))
        raise SystemExit(0)
    ready = {"ready": True, "phase": "ready", "cleanup": "complete"}
    probe = Mock(return_value=ready)
    monkeypatch.setattr(computer_use, "_cu_doctor", doctor)
    monkeypatch.setattr(canary, "_tool_session_readiness", probe)
    assert canary._doctor_probe() == 0
    result = json.loads(capsys.readouterr().out)
    assert result["hermes_driver_overall"] == "ok"
    assert result["hermes_session_readiness"] == ready
    probe.assert_called_once_with()


def test_existing_readiness_report_is_not_replayed(monkeypatch, capsys):
    from hermes_cli.subcommands import computer_use
    ready = {"ready": True, "phase": "ready", "cleanup": "complete"}
    monkeypatch.setattr(computer_use, "_cu_doctor", lambda args: print(json.dumps(
        {"hermes_driver_overall": "ok", "hermes_session_readiness": ready})))
    probe = Mock(side_effect=AssertionError("Must not create a second session"))
    monkeypatch.setattr(canary, "_tool_session_readiness", probe)
    assert canary._doctor_probe() == 0
    assert json.loads(capsys.readouterr().out)["hermes_session_readiness"] == ready
    probe.assert_not_called()


def test_probe_owns_and_closes_only_its_metadata_session(monkeypatch):
    from tools.computer_use import cua_backend_session
    thread = SimpleNamespace(is_alive=lambda: False)
    future = SimpleNamespace(done=lambda: True)
    bridge = Mock(_thread=thread)
    session = Mock(_lifecycle_future=future)
    session.call_tool.return_value = {"isError": False, "width": 1920, "height": 1080}
    make_bridge, make_session = Mock(return_value=bridge), Mock(return_value=session)
    monkeypatch.setattr(cua_backend_session, "_AsyncBridge", make_bridge)
    monkeypatch.setattr(cua_backend_session, "_CuaDriverSession", make_session)
    result = canary._tool_session_readiness()
    assert result["ready"] and result["cleanup"] == "complete"
    make_session.assert_called_once_with(bridge)
    session.call_tool.assert_called_once_with("get_screen_size", {}, timeout=20)
    session.stop.assert_called_once_with()
    bridge.stop.assert_called_once_with()


def test_incomplete_transport_cleanup_is_not_reported_ready(monkeypatch):
    from tools.computer_use import cua_backend_session
    bridge = Mock(_thread=SimpleNamespace(is_alive=lambda: False))
    session = Mock(_lifecycle_future=SimpleNamespace(done=lambda: False))
    session.call_tool.return_value = {"isError": False}
    monkeypatch.setattr(cua_backend_session, "_AsyncBridge", lambda: bridge)
    monkeypatch.setattr(cua_backend_session, "_CuaDriverSession", lambda ignored: session)
    result = canary._tool_session_readiness()
    assert not result["ready"] and result["cleanup"] == "incomplete"


def test_probe_failure_still_attempts_both_cleanup_operations(monkeypatch, caplog):
    from tools.computer_use import cua_backend_session
    bridge = Mock(_thread=SimpleNamespace(is_alive=lambda: False))
    session = Mock(_lifecycle_future=SimpleNamespace(done=lambda: True))
    session.call_tool.side_effect = RuntimeError("synthetic metadata failure")
    session.stop.side_effect = RuntimeError("synthetic cleanup failure")
    monkeypatch.setattr(cua_backend_session, "_AsyncBridge", lambda: bridge)
    monkeypatch.setattr(cua_backend_session, "_CuaDriverSession", lambda ignored: session)
    result = canary._tool_session_readiness()
    assert not result["ready"] and result["cleanup"] == "incomplete"
    assert result["error_class"] == "RuntimeError"
    session.stop.assert_called_once_with()
    bridge.stop.assert_called_once_with()
    assert len(caplog.records) == 2
    assert all(record.exc_info for record in caplog.records)
