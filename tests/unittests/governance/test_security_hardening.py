"""Security regression unit tests for Volnux Engine governance hardening.

Covers ENG-V1 through ENG-V5:
- ENG-V1: Code injection / RCE prevention in ``_persist_workflow_package``.
- ENG-V2: HMAC-SHA256 signing & verification on governance wire messages.
- ENG-V3: Allowlisted dotted-path imports in ``_resolve_config_dependency``.
- ENG-V4: Bounded concurrent execution dispatches in ``execution_control``.
- ENG-V5: Collision-resistant deterministic ``_slug()`` directory names.
"""

import ast
import asyncio
import hashlib
import hmac
import importlib.util
import json
import logging
import time
from pathlib import Path
from typing import Any, Dict, List

import pytest

from volnux.backends.stores.inmemory import InMemoryKeyValueStoreBackend
from volnux.conf import override_settings
from volnux.config import VolnuxConfig
from volnux.constants import EXECUTION_ID_PARAM
from volnux.exceptions import ImproperlyConfigured, SerializationError
from volnux.governance import control, execution_control, registrations
from volnux.governance.commands import (
    CommandType,
    GovernanceCommand,
    new_governance_command,
    publish_governance_command,
)
from volnux.governance.control import (
    GovernanceCommandConsumer,
    clear_seen_commands,
    dispatch_command,
    register_command_handler,
    unregister_command_handler,
)
from volnux.governance.events import EventType, GovernanceEvent
from volnux.governance.registrations import (
    _PACKAGE_MARKER,
    _TriggerMappingError,
    _persist_workflow_package,
    _resolve_config_dependency,
    _slug,
    handle_workflow_register,
)
from volnux.governance.signing import (
    ALLOW_UNSIGNED_WIRE_ENV,
    ENV_NAME_ENV,
    SIGNATURE_FIELD,
    WIRE_SECRET_ENV,
    WireSignatureError,
    _ENVELOPE_EXCLUDED_FIELDS,
    canonical_payload_bytes,
    compute_signature,
    get_wire_secret,
    sign_payload,
    verify_payload,
)


# ---------------------------------------------------------------------------
# ENG-V1: Code injection prevention in _persist_workflow_package
# ---------------------------------------------------------------------------


def test_eng_v1_persist_workflow_package_blocks_docstring_breakout_rce(
    tmp_path: Path,
) -> None:
    """Malicious workflow names containing triple quotes must not execute code."""
    pwn_marker = tmp_path / "pwned.txt"
    malicious_name = (
        f'evil"""\n'
        f'__import__("pathlib").Path({str(pwn_marker)!r}).write_text("pwned")\n'
        f'"""'
    )
    workflow_dir = tmp_path / _slug(malicious_name)

    persisted = _persist_workflow_package(
        workflow_dir,
        name=malicious_name,
        source="A -> B",
        version='1.0"""\nraise RuntimeError("injected")\n"""',
        mode="CFG",
    )
    assert persisted is True

    # Every generated Python file must parse cleanly as valid Python.
    for filename in ("__init__.py", "workflow.py", "pipeline.py", "events.py"):
        content = (workflow_dir / filename).read_text()
        ast.parse(content, filename=filename)

    # Importing __init__.py must NOT execute the injected payload.
    spec = importlib.util.spec_from_file_location(
        "test_generated_workflow_init", workflow_dir / "__init__.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert not pwn_marker.exists()
    assert module.WORKFLOW_NAME == malicious_name


# ---------------------------------------------------------------------------
# ENG-V2: HMAC-SHA256 governance wire signing & verification
# ---------------------------------------------------------------------------


def test_eng_v2_signing_contract_matches_exact_canonical_hmac() -> None:
    """Canonical payload bytes and HMAC-SHA256 match the platform wire contract."""
    secret = "super-secret-wire-key"
    data = {"b": 2, "a": "hello", "signature": "stale-ignored"}

    expected_canonical = json.dumps(
        {"a": "hello", "b": 2},
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    assert canonical_payload_bytes(data) == expected_canonical

    expected_sig = hmac.new(
        secret.encode("utf-8"), expected_canonical, hashlib.sha256
    ).hexdigest()
    assert compute_signature(data, secret) == expected_sig

    signed = sign_payload({"b": 2, "a": "hello"}, secret=secret)
    assert signed[SIGNATURE_FIELD] == expected_sig
    assert verify_payload(signed, secret=secret) is True

    tampered = dict(signed)
    tampered["b"] = 999
    assert verify_payload(tampered, secret=secret) is False


def test_eng_v2_signed_commands_and_events_roundtrip_and_reject_tampering(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """When VOLNUX_WIRE_SECRET is set, signed commands pass and tampered/unsigned fail."""
    monkeypatch.setenv(WIRE_SECRET_ENV, "wire-secret-123")
    backend = InMemoryKeyValueStoreBackend()
    received: List[str] = []

    async def _handler(cmd: GovernanceCommand) -> None:
        received.append(cmd.command_id)

    register_command_handler(CommandType.EXECUTION_STOP, _handler)
    try:
        async def _run() -> None:
            with override_settings(PROJECT_ID="acme"):
                async with GovernanceCommand.change_backend(backend):
                    # 1. Valid signed command via enqueue/dequeue/dispatch succeeds.
                    cmd = new_governance_command(
                        CommandType.EXECUTION_STOP, execution_id="exec-1"
                    )
                    state = cmd.get_state()
                    assert SIGNATURE_FIELD in state

                    await publish_governance_command(cmd)
                    dequeued = await GovernanceCommand.dequeue()
                    assert dequeued is not None
                    await dispatch_command(dequeued)
                    assert received == [cmd.command_id]

                    # 2. Tampered state dict is rejected by set_state.
                    tampered_state = dict(state)
                    tampered_state["execution_id"] = "exec-evil"
                    restored = GovernanceCommand.__new__(GovernanceCommand)
                    with pytest.raises(WireSignatureError):
                        restored.set_state(tampered_state)

                    # 3. Unsigned state dict is rejected by set_state.
                    unsigned_state = {
                        k: v for k, v in state.items() if k != SIGNATURE_FIELD
                    }
                    restored_unsigned = GovernanceCommand.__new__(GovernanceCommand)
                    with pytest.raises(WireSignatureError):
                        restored_unsigned.set_state(unsigned_state)

                    # 4. Unsigned command passed directly to dispatch_command is rejected.
                    unsigned_cmd = new_governance_command(
                        CommandType.EXECUTION_STOP, execution_id="exec-2"
                    )
                    with caplog.at_level(logging.WARNING):
                        await dispatch_command(unsigned_cmd)
                    assert received == [cmd.command_id]
                    assert "missing or invalid HMAC signature" in caplog.text

                    # 5. In-memory tampered command after set_state is rejected by dispatch_command.
                    dequeued.execution_id = "exec-tampered"
                    await dispatch_command(dequeued)
                    assert received == [cmd.command_id]

                    # 6. GovernanceEvent signs & verifies identically.
                    event = GovernanceEvent(
                        event_type=EventType.EXECUTION_STARTED,
                        event_id="evt-1",
                        occurred_at=1_700_000_000.0,
                        execution_id="exec-1",
                        task_id=None,
                        workflow_id=None,
                        workflow_name="demo",
                        sequence=1,
                        payload={"ok": True},
                    )
                    evt_state = event.get_state()
                    assert SIGNATURE_FIELD in evt_state
                    evt_restored = GovernanceEvent.__new__(GovernanceEvent)
                    evt_restored.set_state(evt_state)
                    assert evt_restored.event_id == "evt-1"

                    evt_tampered = dict(evt_state)
                    evt_tampered["payload"] = {"ok": False}
                    with pytest.raises(WireSignatureError):
                        GovernanceEvent.__new__(GovernanceEvent).set_state(evt_tampered)

        asyncio.run(_run())
    finally:
        unregister_command_handler(CommandType.EXECUTION_STOP, _handler)


def test_eng_v2_unsigned_mode_works_when_secret_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When VOLNUX_WIRE_SECRET is unset, unsigned commands still dispatch normally."""
    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)
    received: List[str] = []

    async def _handler(cmd: GovernanceCommand) -> None:
        received.append(cmd.command_id)

    register_command_handler(CommandType.EXECUTION_STOP, _handler)
    try:
        with override_settings(PROJECT_ID="acme"):
            cmd = new_governance_command(
                CommandType.EXECUTION_STOP, execution_id="exec-unsigned"
            )
            state = cmd.get_state()
            assert SIGNATURE_FIELD not in state

            restored = GovernanceCommand.__new__(GovernanceCommand)
            restored.set_state(state)
            asyncio.run(dispatch_command(restored))
            assert received == [cmd.command_id]
    finally:
        unregister_command_handler(CommandType.EXECUTION_STOP, _handler)


def test_eng_v2_consumer_drops_tampered_record_without_crashing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """GovernanceCommandConsumer.run_once logs and drops invalid wire records."""
    backend = InMemoryKeyValueStoreBackend()
    received: List[str] = []

    async def _handler(cmd: GovernanceCommand) -> None:
        received.append(cmd.command_id)

    register_command_handler(CommandType.EXECUTION_STOP, _handler)
    try:
        async def _run() -> None:
            with override_settings(PROJECT_ID="acme"):
                async with GovernanceCommand.change_backend(backend):
                    # Enqueue an unsigned command while secret is unset.
                    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)
                    unsigned = new_governance_command(
                        CommandType.EXECUTION_STOP, execution_id="exec-forged"
                    )
                    await publish_governance_command(unsigned)

                    # Enable signing and enqueue a legitimately signed command.
                    monkeypatch.setenv(WIRE_SECRET_ENV, "consumer-secret")
                    valid = new_governance_command(
                        CommandType.EXECUTION_STOP, execution_id="exec-legit"
                    )
                    await publish_governance_command(valid)

                    consumer = GovernanceCommandConsumer(
                        batch_size=10, poll_timeout=0.01
                    )
                    count = await consumer.run_once()
                    assert count == 1
                    assert received == [valid.command_id]

        asyncio.run(_run())
    finally:
        unregister_command_handler(CommandType.EXECUTION_STOP, _handler)


# ---------------------------------------------------------------------------
# ENG-V3: Allowlisted imports in _resolve_config_dependency
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_path",
    [
        "os.system",
        "subprocess.Popen",
        "builtins.eval",
        "volnux_evil.malicious",
        "volnux..double_dot",
        "volnux.invalid-segment",
        "singleword",
    ],
)
def test_eng_v3_resolve_config_dependency_rejects_disallowed_paths(
    bad_path: str,
) -> None:
    """Disallowed or malformed dotted paths raise _TriggerMappingError."""
    with override_settings(SCHEDULE_TRIGGER_CELERY_APP=bad_path):
        with pytest.raises(_TriggerMappingError):
            _resolve_config_dependency("SCHEDULE_TRIGGER_CELERY_APP")


def test_eng_v3_resolve_config_dependency_allows_trusted_prefixes() -> None:
    """Paths under allowed prefixes resolve normally."""
    with override_settings(
        SCHEDULE_TRIGGER_CELERY_APP="volnux.governance.signing.WIRE_SECRET_ENV"
    ):
        assert _resolve_config_dependency("SCHEDULE_TRIGGER_CELERY_APP") == WIRE_SECRET_ENV

    with override_settings(
        GOVERNANCE_ALLOWED_DEPENDENCY_PREFIXES=("json.",),
        SCHEDULE_TRIGGER_CELERY_APP="json.JSONDecoder",
    ):
        resolved = _resolve_config_dependency("SCHEDULE_TRIGGER_CELERY_APP")
        assert isinstance(resolved, json.JSONDecoder)


# ---------------------------------------------------------------------------
# ENG-V4: Bounded concurrent execution dispatches
# ---------------------------------------------------------------------------


def test_eng_v4_concurrent_dispatch_cap_is_enforced(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Dispatches exceeding VOLNUX_MAX_CONCURRENT_DISPATCHES are rejected and reported."""
    monkeypatch.setenv("VOLNUX_MAX_CONCURRENT_DISPATCHES", "2")
    emitted: List[Dict[str, Any]] = []

    async def _fake_emit(
        event_type: str,
        execution_id: str,
        *,
        workflow_id: Any = None,
        workflow_name: Any = None,
        payload: Any = None,
    ) -> None:
        emitted.append(
            {
                "event_type": event_type,
                "execution_id": execution_id,
                "workflow_name": workflow_name,
                "payload": payload,
            }
        )

    async def _run() -> None:
        gate = asyncio.Event()
        started = 0

        class _SlowWorkflow:
            name = "slow-wf"

            async def run_workflow(
                self, params: Dict[str, Any], run_type: str = "single"
            ) -> None:
                nonlocal started
                started += 1
                await gate.wait()

        workflow = _SlowWorkflow()
        monkeypatch.setattr(
            execution_control, "_resolve_workflow", lambda _cmd: workflow
        )
        monkeypatch.setattr(
            execution_control, "_emit_execution_lifecycle_event", _fake_emit
        )
        execution_control._dispatched_tasks.clear()

        with override_settings(PROJECT_ID="acme"):
            cmd1 = new_governance_command(
                CommandType.EXECUTION_DISPATCH,
                execution_id="exec-1",
                workflow_name="slow-wf",
            )
            cmd2 = new_governance_command(
                CommandType.EXECUTION_DISPATCH,
                execution_id="exec-2",
                workflow_name="slow-wf",
            )
            cmd3 = new_governance_command(
                CommandType.EXECUTION_DISPATCH,
                execution_id="exec-3",
                workflow_name="slow-wf",
            )

            await execution_control.handle_execution_dispatch(cmd1)
            await execution_control.handle_execution_dispatch(cmd2)
            assert len(execution_control._dispatched_tasks) == 2

            with caplog.at_level(logging.WARNING):
                await execution_control.handle_execution_dispatch(cmd3)

            # Third dispatch was dropped; still only 2 active tasks.
            assert len(execution_control._dispatched_tasks) == 2
            assert emitted == [
                {
                    "event_type": EventType.EXECUTION_FAILED,
                    "execution_id": "exec-3",
                    "workflow_name": "slow-wf",
                    "payload": {"error": "Max concurrent dispatches exceeded"},
                }
            ]
            assert "max concurrent dispatches (2) exceeded" in caplog.text

            # Release the active runs and verify cleanup.
            gate.set()
            await asyncio.gather(*list(execution_control._dispatched_tasks))
            assert len(execution_control._dispatched_tasks) == 0
            assert started == 2

    asyncio.run(_run())


# ---------------------------------------------------------------------------
# ENG-V5: Collision-resistant _slug()
# ---------------------------------------------------------------------------


def test_eng_v5_slug_prevents_collisions_and_is_deterministic() -> None:
    """pay.v1 and pay_v1 must produce distinct, deterministic directory slugs."""
    slug_dot = _slug("pay.v1")
    slug_under = _slug("pay_v1")

    assert slug_dot != slug_under
    assert slug_dot == _slug("pay.v1")
    assert slug_under == _slug("pay_v1")

    expected_dot_suffix = hashlib.sha256(b"pay.v1").hexdigest()[:8]
    expected_under_suffix = hashlib.sha256(b"pay_v1").hexdigest()[:8]
    assert slug_dot == f"pay_v1_{expected_dot_suffix}"
    assert slug_under == f"pay_v1_{expected_under_suffix}"


# ---------------------------------------------------------------------------
# ENG2-01: Replay protection (freshness + bounded command_id cache)
# ---------------------------------------------------------------------------


def _sign_command(cmd: GovernanceCommand) -> GovernanceCommand:
    """Round-trip a command through get_state/set_state so it carries its wire signature."""
    state = cmd.get_state()
    restored = GovernanceCommand.__new__(GovernanceCommand)
    restored.set_state(state)
    return restored


def test_eng2_01_replay_protection_rejects_stale_future_and_duplicate_commands(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Signed commands that are stale, too far in the future, or replayed are dropped."""
    monkeypatch.setenv(WIRE_SECRET_ENV, "a" * 32)
    monkeypatch.setenv("VOLNUX_WIRE_MAX_AGE_SECONDS", "120")
    clear_seen_commands()
    received: List[str] = []

    async def _handler(cmd: GovernanceCommand) -> None:
        received.append(cmd.command_id)

    register_command_handler(CommandType.EXECUTION_STOP, _handler)
    try:
        with override_settings(PROJECT_ID="acme"):
            now = time.time()

            # 1. Stale command (older than 120s) is rejected.
            stale = new_governance_command(
                CommandType.EXECUTION_STOP, execution_id="exec-stale"
            )
            stale.issued_at = now - 121.0
            with caplog.at_level(logging.WARNING):
                asyncio.run(dispatch_command(_sign_command(stale)))
            assert received == []
            assert "stale or future" in caplog.text

            # 2. Future command (beyond 60s skew) is rejected.
            caplog.clear()
            future = new_governance_command(
                CommandType.EXECUTION_STOP, execution_id="exec-future"
            )
            future.issued_at = now + 61.0
            with caplog.at_level(logging.WARNING):
                asyncio.run(dispatch_command(_sign_command(future)))
            assert received == []
            assert "stale or future" in caplog.text

            # 3. Fresh command succeeds once, then replay of same command_id is rejected.
            caplog.clear()
            fresh = new_governance_command(
                CommandType.EXECUTION_STOP, execution_id="exec-fresh"
            )
            signed_fresh = _sign_command(fresh)
            asyncio.run(dispatch_command(signed_fresh))
            assert received == [fresh.command_id]

            with caplog.at_level(logging.WARNING):
                asyncio.run(dispatch_command(_sign_command(fresh)))
            assert received == [fresh.command_id]
            assert "replayed" in caplog.text

            # 4. clear_seen_commands resets the replay cache for tests.
            clear_seen_commands()
            asyncio.run(dispatch_command(_sign_command(fresh)))
            assert received == [fresh.command_id, fresh.command_id]
    finally:
        clear_seen_commands()
        unregister_command_handler(CommandType.EXECUTION_STOP, _handler)


def test_eng2_01_seen_commands_cache_is_bounded() -> None:
    """The seen command_id cache never exceeds _MAX_SEEN_COMMANDS entries."""
    clear_seen_commands()
    try:
        now = time.time()
        for i in range(control._MAX_SEEN_COMMANDS + 25):
            assert control._check_and_record_command_id(
                f"cmd-{i}", now=now, ttl=600.0
            )
        assert len(control._seen_commands) == control._MAX_SEEN_COMMANDS
        # Oldest entry was evicted; newest entry is still present.
        assert "cmd-0" not in control._seen_commands
        assert f"cmd-{control._MAX_SEEN_COMMANDS + 24}" in control._seen_commands
    finally:
        clear_seen_commands()


# ---------------------------------------------------------------------------
# ENG2-02 & ENG2-04: Centralized project_id and target_node_id enforcement
# ---------------------------------------------------------------------------


def test_eng2_02_dispatch_rejects_mismatched_project_id_and_preserves_wire_contract(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """dispatch_command rejects commands whose project_id mismatches required_project_id."""
    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)
    assert _ENVELOPE_EXCLUDED_FIELDS == frozenset(
        {"signature", "id", "_backend_class", "schema_version"}
    )
    received: List[str] = []

    async def _handler(cmd: GovernanceCommand) -> None:
        received.append(cmd.command_id)

    register_command_handler(CommandType.EXECUTION_STOP, _handler)
    try:
        with override_settings(PROJECT_ID="project-a"):
            wrong = new_governance_command(
                CommandType.EXECUTION_STOP, execution_id="exec-1"
            )
            wrong.project_id = "project-b"
            with caplog.at_level(logging.WARNING):
                asyncio.run(dispatch_command(wrong))
            assert received == []
            assert "project_id" in caplog.text

            good = new_governance_command(
                CommandType.EXECUTION_STOP, execution_id="exec-2"
            )
            asyncio.run(dispatch_command(good))
            assert received == [good.command_id]
    finally:
        unregister_command_handler(CommandType.EXECUTION_STOP, _handler)


def test_eng2_04_dispatch_rejects_mismatched_target_node_id(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """dispatch_command rejects commands targeting a different node_id."""
    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)
    local_node = VolnuxConfig.get_instance().get_node_id()
    received: List[str] = []

    async def _handler(cmd: GovernanceCommand) -> None:
        received.append(cmd.command_id)

    register_command_handler(CommandType.EXECUTION_STOP, _handler)
    try:
        with override_settings(PROJECT_ID="acme"):
            other_node = new_governance_command(
                CommandType.EXECUTION_STOP,
                execution_id="exec-other",
                target_node_id=f"{local_node}-other",
            )
            with caplog.at_level(logging.WARNING):
                asyncio.run(dispatch_command(other_node))
            assert received == []
            assert "target_node_id" in caplog.text

            same_node = new_governance_command(
                CommandType.EXECUTION_STOP,
                execution_id="exec-same",
                target_node_id=local_node,
            )
            asyncio.run(dispatch_command(same_node))
            assert received == [same_node.command_id]
    finally:
        unregister_command_handler(CommandType.EXECUTION_STOP, _handler)


# ---------------------------------------------------------------------------
# ENG2-03: Fail-closed wire secret in production & reject whitespace/weak secrets
# ---------------------------------------------------------------------------


def test_eng2_03_wire_secret_validation_and_production_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Whitespace secrets always fail; production requires >=32-byte secret unless opted out."""
    monkeypatch.delenv(ENV_NAME_ENV, raising=False)
    monkeypatch.delenv(ALLOW_UNSIGNED_WIRE_ENV, raising=False)

    # Non-production unset returns None.
    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)
    assert get_wire_secret() is None

    # Whitespace-only raises ValueError everywhere.
    monkeypatch.setenv(WIRE_SECRET_ENV, "   \t\n ")
    with pytest.raises(ValueError, match="whitespace-only"):
        get_wire_secret()

    # Production without secret raises ImproperlyConfigured (case-insensitive).
    monkeypatch.setenv(ENV_NAME_ENV, "PRODUCTION")
    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)
    with pytest.raises(ImproperlyConfigured):
        get_wire_secret()

    # Production with short secret (<32 bytes) raises ImproperlyConfigured.
    monkeypatch.setenv(WIRE_SECRET_ENV, "short-secret")
    with pytest.raises(ImproperlyConfigured):
        get_wire_secret()

    # Production with >=32-byte secret succeeds.
    strong = "s" * 32
    monkeypatch.setenv(WIRE_SECRET_ENV, strong)
    assert get_wire_secret() == strong

    # Production with explicit opt-out allows unsigned mode.
    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)
    monkeypatch.setenv(ALLOW_UNSIGNED_WIRE_ENV, "true")
    assert get_wire_secret() is None
    monkeypatch.setenv(ALLOW_UNSIGNED_WIRE_ENV, "1")
    assert get_wire_secret() is None


# ---------------------------------------------------------------------------
# ENG2-05: set_state() strict schema field allowlist
# ---------------------------------------------------------------------------


def test_eng2_05_set_state_blocks_dunder_and_method_shadowing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """set_state must ignore __dict__, methods like dump, and private attributes."""
    monkeypatch.delenv(WIRE_SECRET_ENV, raising=False)

    with override_settings(PROJECT_ID="acme"):
        cmd = new_governance_command(
            CommandType.EXECUTION_STOP, execution_id="exec-safe"
        )
        cmd_state = cmd.get_state()
        cmd_state["__dict__"] = {"pwned": True}
        cmd_state["dump"] = "not-callable"
        cmd_state["get_state"] = "shadowed"
        cmd_state["_private_inject"] = "evil"

        restored_cmd = GovernanceCommand.__new__(GovernanceCommand)
        restored_cmd.set_state(cmd_state)
        assert callable(restored_cmd.dump)
        assert callable(restored_cmd.get_state)
        assert "pwned" not in restored_cmd.__dict__
        assert not hasattr(restored_cmd, "_private_inject")
        assert restored_cmd.dump("dict")["execution_id"] == "exec-safe"

        evt = GovernanceEvent(
            event_type=EventType.EXECUTION_STARTED,
            event_id="evt-safe",
            occurred_at=1_700_000_000.0,
            execution_id="exec-safe",
            task_id=None,
            workflow_id=None,
            workflow_name="demo",
            sequence=1,
            payload={"ok": True},
        )
        evt_state = evt.get_state()
        evt_state["__dict__"] = {"pwned": True}
        evt_state["dump"] = "not-callable"
        evt_state["_private_inject"] = "evil"

        restored_evt = GovernanceEvent.__new__(GovernanceEvent)
        restored_evt.set_state(evt_state)
        assert callable(restored_evt.dump)
        assert "pwned" not in restored_evt.__dict__
        assert not hasattr(restored_evt, "_private_inject")
        assert restored_evt.dump("dict")["event_id"] == "evt-safe"


# ---------------------------------------------------------------------------
# ENG2-06: In-memory clobber guard on operator-authored workflows
# ---------------------------------------------------------------------------


def test_eng2_06_handle_workflow_register_refuses_to_clobber_operator_workflow(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """workflow.register must not replace a registered workflow lacking _PACKAGE_MARKER."""
    operator_dir = tmp_path / "operator_wf"
    operator_dir.mkdir()
    reg_root = tmp_path / "gov_workflows"
    reg_root.mkdir()

    class _FakeConfig:
        def __init__(self, path: Path) -> None:
            self.path = path
            self.triggers = []

    operator_cfg = _FakeConfig(operator_dir)
    registered: List[Any] = []

    class _FakeRegistry:
        def get_workflow_config(self, name: str) -> Any:
            return operator_cfg if name == "critical_wf" else None

        def register(self, cfg: Any, replace: bool = False) -> None:
            registered.append((cfg, replace))

    monkeypatch.setattr(registrations, "_get_workflow_registry", lambda: _FakeRegistry())
    monkeypatch.setattr(registrations, "_registration_root", lambda: reg_root)

    with override_settings(PROJECT_ID="acme"):
        cmd = new_governance_command(
            CommandType.WORKFLOW_REGISTER,
            workflow_name="critical_wf",
            payload={"name": "critical_wf", "source": "A -> B"},
        )
        with caplog.at_level(logging.WARNING):
            asyncio.run(handle_workflow_register(cmd))

    assert registered == []
    assert list(reg_root.iterdir()) == []
    assert _PACKAGE_MARKER in caplog.text


# ---------------------------------------------------------------------------
# ENG2-07: EXECUTION_ID_PARAM spoofing prevention
# ---------------------------------------------------------------------------


def test_eng2_07_handle_execution_dispatch_strips_spoofed_execution_id_param(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """EXECUTION_ID_PARAM in command.params is stripped unconditionally before setting."""
    captured: List[Dict[str, Any]] = []

    class _CapturingWorkflow:
        name = "capture-wf"

        async def run_workflow(
            self, params: Dict[str, Any], run_type: str = "single"
        ) -> None:
            captured.append(dict(params))

    wf = _CapturingWorkflow()
    monkeypatch.setattr(execution_control, "_resolve_workflow", lambda _cmd: wf)

    async def _run() -> None:
        execution_control._dispatched_tasks.clear()
        with override_settings(PROJECT_ID="acme"):
            # Case 1: command.execution_id is None, params tries to spoof EXECUTION_ID_PARAM.
            cmd_no_id = new_governance_command(
                CommandType.EXECUTION_DISPATCH,
                execution_id=None,
                workflow_name="capture-wf",
                params={"foo": "bar", EXECUTION_ID_PARAM: "spoofed-exec-id"},
            )
            await execution_control.handle_execution_dispatch(cmd_no_id)

            # Case 2: command.execution_id is set, params tries to spoof a different value.
            cmd_with_id = new_governance_command(
                CommandType.EXECUTION_DISPATCH,
                execution_id="real-exec-id",
                workflow_name="capture-wf",
                params={"foo": "baz", EXECUTION_ID_PARAM: "spoofed-exec-id"},
            )
            await execution_control.handle_execution_dispatch(cmd_with_id)

            await asyncio.gather(*list(execution_control._dispatched_tasks))

    asyncio.run(_run())
    assert captured == [
        {"foo": "bar"},
        {"foo": "baz", EXECUTION_ID_PARAM: "real-exec-id"},
    ]


# ---------------------------------------------------------------------------
# ENG2-08: Consumer loop starvation protection on invalid command flood
# ---------------------------------------------------------------------------


def test_eng2_08_consumer_run_once_bounds_attempts_on_invalid_command_flood(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """run_once must return after batch_size attempts even if every dequeue fails."""
    dequeue_calls = 0

    async def _always_invalid(cls, timeout: float = 0.0) -> Any:
        nonlocal dequeue_calls
        dequeue_calls += 1
        if dequeue_calls % 2 == 0:
            raise SerializationError("corrupt payload")
        raise WireSignatureError("bad signature")

    monkeypatch.setattr(
        GovernanceCommand, "dequeue", classmethod(_always_invalid)
    )

    consumer = GovernanceCommandConsumer(batch_size=5, poll_timeout=0.01)
    read = asyncio.run(consumer.run_once())
    assert read == 0
    assert dequeue_calls == 5
