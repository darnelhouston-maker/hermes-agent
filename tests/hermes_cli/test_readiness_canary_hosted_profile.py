"""A hosted profile uses its proven existing owner, never an arbitrary host."""
from unittest.mock import Mock
import pytest
from gateway.host_attach import HostGateway
from hermes_cli import computer_use_readiness_canary as canary


@pytest.mark.platforms("windows")
@pytest.mark.parametrize("case,ready", [
    ("served", True), ("foreign_root", False), ("removed", False),
    ("changed_pid", False), ("session0", False), ("other_session", False),
    ("dictionary_served", True), ("dictionary_foreign_home", False),
])
def test_hosted_profile_requires_exact_home_live_membership_and_desktop_session(
    tmp_path, monkeypatch, case, ready,
):
    from gateway import control_socket, host_attach
    from hermes_platform import host
    root = tmp_path / "owner"
    home = root / "profiles" / "worker"
    owner_home = tmp_path / "foreign" if case == "foreign_root" else root
    owner = HostGateway(7476, owner_home, ("default", "worker"))
    identity = {"pid": 7477 if case == "changed_pid" else 7476,
                "hermes_home": str(owner_home),
                "served_profiles": ["default"] if case == "removed" else ["default", "worker"]}
    if case.startswith("dictionary_"):
        declared = home if case == "dictionary_served" else tmp_path / "other" / "profiles" / "worker"
        identity["served_profiles"] = [{"profile_id": str(declared), "home": str(declared)}]
    monkeypatch.setattr(canary, "_requires_local_desktop", lambda path: True)
    monkeypatch.setattr(host_attach, "host_gateway_serving", lambda *a, **kw: owner)
    identify = Mock(side_effect=lambda path, **kw: None if path == home else identity)
    monkeypatch.setattr(control_socket, "identify_gateway", identify)
    owner_session = 0 if case == "session0" else 2 if case == "other_session" else 1
    monkeypatch.setattr(host, "process_session_id", lambda pid=None: 1 if pid is None else owner_session)
    result = canary._gateway_desktop_context(home, timeout=2)
    assert result["ready"] is ready
    if ready:
        assert result["gateway_pid"] == 7476
        assert result["gateway_session_id"] == result["canary_session_id"] == 1
