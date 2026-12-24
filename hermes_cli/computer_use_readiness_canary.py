#!/usr/bin/env python3
"""Compare cua-driver health with a real, no-action Hermes session handshake."""

from __future__ import annotations

import argparse
import contextlib
import importlib.util
import io
import json
import logging
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]

REMINDER_SECONDS = 6 * 60 * 60


def _runtime_root() -> Path:
    import hermes_cli
    return Path(hermes_cli.__file__).resolve().parents[1]


def _requires_local_desktop(home: Path) -> bool:
    from hermes_cli.config_effective import load_user_config_effective
    config = load_user_config_effective(home / "config.yaml", fail_closed=True)
    backends = []
    for section, default in (("terminal", "local"), ("computer_use", "cua")):
        settings = config.get(section, {})
        if not isinstance(settings, dict) or not isinstance(settings.get("backend", default), str):
            raise ValueError("invalid backend settings")
        backends.append(settings.get("backend", default).strip() or default)
    return backends == ["local", "cua"]


def _process_session_id(pid: int | None = None) -> int | None:
    from hermes_platform import host
    if callable(probe := getattr(host, "process_session_id", None)):
        return probe(pid)
    path = ROOT / "hermes_platform" / "host" / "readiness_session.py"
    spec = importlib.util.spec_from_file_location("_hermes_readiness_session", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.process_session_id(pid)


def _default_home() -> Path:
    if value := os.environ.get("HERMES_HOME"):
        return Path(value).expanduser()
    if os.name == "nt" and (local := os.environ.get("LOCALAPPDATA")):
        return Path(local) / "hermes"
    return Path.home() / ".hermes"


def _profiles(root: Path) -> list[tuple[str, Path]]:
    found = [("default", root)]
    profiles = root / "profiles"
    if profiles.is_dir():
        found.extend((path.name, path) for path in sorted(profiles.iterdir()) if path.is_dir())
    return found


def _gateway_identity_for_home(target: Path, *, timeout: float):
    """Resolve a standalone owner or the host already serving this exact profile."""
    from gateway.control_socket import identify_gateway
    from gateway.host_attach import HostGateway, host_gateway_serving, profile_name_for_home

    identity = identify_gateway(target, timeout=timeout)
    if identity is not None:
        return identity, target
    profile = profile_name_for_home(target)
    owner = host_gateway_serving(profile, wait_for_channel=timeout)
    if owner is None:
        return None, target
    owner_home = owner.home.resolve()
    profile_home = owner_home if profile == "default" else owner_home / "profiles" / profile
    if profile_home.resolve() != target:
        return None, target
    identity = identify_gateway(owner_home, timeout=timeout)
    if not isinstance(identity, dict) or identity.get("pid") != owner.pid:
        return None, target
    served = identity.get("served_profiles")
    if not isinstance(served, list):
        return None, target
    matches_home = False
    for entry in served:
        if isinstance(entry, dict):
            declared = entry.get("home") or entry.get("profile_id")
            if isinstance(declared, str) and Path(declared).is_absolute():
                matches_home |= Path(declared).resolve() == target
        elif isinstance(entry, str):
            matches_home |= HostGateway(owner.pid, owner_home, (entry,)).serves(profile)
    if not matches_home:
        return None, target
    return identity, owner_home


def _gateway_desktop_context(home: Path, *, timeout: float) -> dict[str, Any]:
    """Check the exact profile's proven live owner, never desktop contents."""
    context = {"status": "not-applicable", "ready": None, "reason": None,
               "gateway_pid": None, "gateway_session_id": None, "canary_session_id": None}
    if sys.platform != "win32":
        return context
    try:
        target = home.resolve()
        if not _requires_local_desktop(target):
            context["reason"] = "remote_or_headless_backend"
            return context
    except (OSError, RuntimeError, TypeError, ValueError):
        return {**context, "status": "fail", "ready": False, "reason": "gateway_config_unavailable"}
    context.update(status="fail", ready=False)
    try:
        identity, expected_owner_home = _gateway_identity_for_home(target, timeout=timeout)
        if identity is None:
            return {**context, "status": "not-checked", "reason": "gateway_owner_unavailable"}
        if not isinstance(identity, dict):
            return {**context, "reason": "gateway_identity_invalid"}
        owner_home, pid = identity.get("hermes_home"), identity.get("pid")
        if (not isinstance(owner_home, str) or not Path(owner_home).is_absolute()
                or Path(owner_home).resolve() != expected_owner_home):
            return {**context, "reason": "gateway_home_mismatch"}
        if type(pid) is not int or not 0 < pid <= 0xFFFFFFFF:
            return {**context, "reason": "gateway_pid_invalid"}
        context.update(gateway_pid=pid, canary_session_id=_process_session_id(),
                       gateway_session_id=_process_session_id(pid))
    except (OSError, RuntimeError, TypeError, ValueError):
        return {**context, "reason": "gateway_session_query_unavailable"}
    current, owner = context["canary_session_id"], context["gateway_session_id"]
    if current is None or owner is None:
        return {**context, "reason": "gateway_session_query_unavailable"}
    if current == 0 or owner == 0:
        return {**context, "reason": "gateway_noninteractive_session"}
    if current != owner:
        return {**context, "reason": "gateway_session_mismatch"}
    return {**context, "status": "pass", "ready": True}


def _probe(profile: str, home: Path, *, timeout: float) -> dict[str, Any]:
    env = dict(os.environ)
    env["HERMES_HOME"] = str(home)
    env["PYTHONUTF8"] = "1"
    env["CUA_DRIVER_RS_TELEMETRY_ENABLED"] = "0"
    command = [
        sys.executable,
        "-I", "-c",
        "import sys,runpy;sys.path.insert(0,sys.argv[1]);import hermes_bootstrap;source=sys.argv[2];"
        "sys.argv=[source,'--probe-doctor'];runpy.run_path(source,run_name='__main__')",
        str(_runtime_root()), str(Path(__file__).resolve()),
    ]
    began = time.monotonic()
    try:
        result = subprocess.run(
            command,
            cwd=_runtime_root(),
            env=env,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            stdin=subprocess.DEVNULL,
            check=False,
        )
        payload = json.loads(result.stdout)
        readiness = payload.get("hermes_session_readiness") or {}
        identity = payload.get("hermes_identity") or {}
        driver_version = (
            identity.get("cli_version")
            or payload.get("driver_version")
            or "unknown"
        )
        ok = (
            result.returncode == 0
            and payload.get("hermes_driver_overall") == "ok"
            and readiness.get("ready") is True
            and readiness.get("cleanup") == "complete"
        )
        gateway_context = _gateway_desktop_context(home, timeout=min(timeout, 2.0))
        gateway_failed = gateway_context["ready"] is False
        return {
            "profile": profile,
            "ok": ok and not gateway_failed,
            "gateway_context": gateway_context,
            "driver_overall": payload.get("hermes_driver_overall"),
            "driver_version": driver_version,
            "phase": "gateway-desktop-context" if gateway_failed else readiness.get("phase") or "not-reported",
            "elapsed_ms": readiness.get("elapsed_ms") or round((time.monotonic() - began) * 1000),
            "cleanup": readiness.get("cleanup") or "not-reported",
            "error_class": "GatewayDesktopContextUnavailable" if gateway_failed else readiness.get("error_class"),
            "reason": gateway_context["reason"] if gateway_failed else readiness.get("reason"),
        }
    except subprocess.TimeoutExpired:
        return {
            "profile": profile,
            "ok": False,
            "driver_overall": "unknown",
            "driver_version": "unknown",
            "phase": "canary-timeout",
            "elapsed_ms": round((time.monotonic() - began) * 1000),
            "cleanup": "subprocess-terminated",
            "error_class": "TimeoutExpired",
            "reason": "bounded readiness probe timed out",
        }
    except (OSError, ValueError, TypeError) as exc:
        return {
            "profile": profile,
            "ok": False,
            "driver_overall": "unknown",
            "driver_version": "unknown",
            "phase": "canary-protocol",
            "elapsed_ms": round((time.monotonic() - began) * 1000),
            "cleanup": "complete",
            "error_class": type(exc).__name__,
            "reason": "readiness probe did not return valid metadata",
        }


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


def _event_log(kind: str, result: dict[str, Any]) -> None:
    if os.name != "nt":
        return
    event_type = "INFORMATION" if kind == "recovered" else "ERROR"
    message = (
        f"Hermes computer-use readiness {kind}; host={socket.gethostname()}; "
        f"profile={result['profile']}; phase={result['phase']}; "
        f"driver={result['driver_overall']}; "
        f"version={result.get('driver_version') or 'unknown'}; "
        f"cleanup={result['cleanup']}; "
        f"error={result.get('error_class') or 'none'}"
    )
    try:
        subprocess.run(
            [
                "eventcreate",
                "/T",
                event_type,
                "/ID",
                "100",
                "/L",
                "APPLICATION",
                "/SO",
                "HermesComputerUse",
                "/D",
                message,
            ],
            timeout=10,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        pass


def run(*, root: Path, timeout: float = 45.0, now: int | None = None) -> dict[str, Any]:
    now = int(time.time()) if now is None else now
    state_path = root / "state" / "computer_use_readiness_canary.json"
    try:
        previous = json.loads(state_path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError, TypeError):
        previous = {}

    old_by_profile = {
        row.get("profile"): row
        for row in previous.get("results", [])
        if isinstance(row, dict)
    }
    results = [_probe(name, home, timeout=timeout) for name, home in _profiles(root)]
    events: list[dict[str, Any]] = []
    for result in results:
        old = old_by_profile.get(result["profile"], {})
        reminder_due = now - int(old.get("alerted_at") or 0) >= REMINDER_SECONDS
        if not result["ok"] and (old.get("ok") is not False or reminder_due):
            result["alerted_at"] = now
            events.append({"kind": "mismatch", "profile": result["profile"]})
            _event_log("mismatch", result)
        elif result["ok"] and old.get("ok") is False:
            events.append({"kind": "recovered", "profile": result["profile"]})
            _event_log("recovered", result)
        elif old.get("alerted_at"):
            result["alerted_at"] = old["alerted_at"]

    payload = {
        "schema_version": 1,
        "host": socket.gethostname(),
        "checked_at": now,
        "ok": all(result["ok"] for result in results),
        "results": results,
        "events": events,
    }
    _atomic_json(state_path, payload)
    return payload


def _tool_session_readiness() -> dict[str, Any]:
    """Open and close a private diagnostic MCP session; query screen dimensions only."""
    from tools.computer_use.cua_backend_session import _AsyncBridge, _CuaDriverSession
    bridge = _AsyncBridge()
    session = _CuaDriverSession(bridge)
    error = None
    cleanup_errors = []
    began = time.monotonic()
    future = None
    thread = None
    phase = "not-started"
    try:
        session.start()
        future = session._lifecycle_future
        thread = bridge._thread
        result = session.call_tool("get_screen_size", {}, timeout=20)
        if result.get("isError") is not False:
            raise RuntimeError("desktop_metadata_probe_failed")
        phase = "ready"
    except Exception as exc:
        logging.getLogger(__name__).exception("Private diagnostic session failed")
        error = type(exc).__name__
        phase = str(getattr(session, "_startup_phase", phase))
    finally:
        for operation in (session.stop, bridge.stop):
            try:
                operation()
            except Exception as exc:
                logging.getLogger(__name__).exception("Private diagnostic session cleanup failed")
                cleanup_errors.append(type(exc).__name__)
    cleanup = not cleanup_errors and (future is None or future.done()) and (thread is None or not thread.is_alive())
    return {"ready": error is None and phase == "ready" and cleanup,
            "phase": phase, "elapsed_ms": round((time.monotonic() - began) * 1000),
            "cleanup": "complete" if cleanup else "incomplete", "error_class": error,
            "reason": None if error is None and cleanup else error or "session_cleanup_incomplete"}


def _doctor_probe() -> int:
    from hermes_cli.subcommands.computer_use import _cu_doctor
    output = io.StringIO()
    exit_code = 0
    with contextlib.redirect_stdout(output):
        try:
            _cu_doctor(argparse.Namespace(include=[], skip=[], json=True, session_ready=True))
        except SystemExit as exc:
            exit_code = int(exc.code or 0)
    payload = json.loads(output.getvalue())
    payload.setdefault("hermes_driver_overall", payload.get("overall"))
    if "hermes_session_readiness" not in payload:
        payload["hermes_session_readiness"] = _tool_session_readiness()
    print(json.dumps(payload))
    return exit_code


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--hermes-home", type=Path, default=_default_home())
    parser.add_argument("--timeout", type=float, default=45.0)
    parser.add_argument("--probe-doctor", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.probe_doctor:
        return _doctor_probe()
    payload = run(root=args.hermes_home.expanduser(), timeout=args.timeout)
    print(json.dumps(payload, sort_keys=True))
    return 0 if payload["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
