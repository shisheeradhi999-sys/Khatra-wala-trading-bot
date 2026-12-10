import asyncio
import threading

import pytest

from haise_hunter import ml_runtime


@pytest.mark.asyncio
async def test_stop_event_wakes_research_poll_without_waiting_for_interval():
    stop_event = asyncio.Event()
    waiter = asyncio.create_task(ml_runtime._wait_for_stop_or_timeout(stop_event, 60))
    await asyncio.sleep(0)
    stop_event.set()

    assert await asyncio.wait_for(waiter, timeout=1) is True


@pytest.mark.asyncio
async def test_research_loop_drains_inflight_thread_before_returning(tmp_path, monkeypatch):
    import json

    from haise_hunter import ml_paths, ml_samples

    lab = tmp_path / "ml-lab"
    lab.mkdir()
    (lab / "latest.json").write_text(json.dumps({}), encoding="utf-8")
    monkeypatch.setattr(ml_runtime, "LAB", lab)

    source = (tmp_path / "source.db").resolve()
    source.touch()
    monkeypatch.setattr(ml_paths, "research_database_path", lambda: source)
    monkeypatch.setattr(
        ml_runtime,
        "load_json",
        lambda path, default=None: (
            {"status": "rejected"} if path.name == "serving.json" else (default or {})
        ),
    )

    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def blocking_tick(_source, *, allow_paper=False):
        started.set()
        if not release.wait(timeout=5):
            raise TimeoutError("test did not release the in-flight tick")
        finished.set()

    monkeypatch.setattr(ml_runtime, "tick", blocking_tick)

    class Rpc:
        closed = False

        async def aclose(self):
            self.closed = True

    class Reader:
        rpc = Rpc()

    reader = Reader()
    monkeypatch.setattr(ml_samples, "public_reader", lambda: reader)

    async def notify(_message, _dedupe_key):
        return True

    async def control_flag(_key):
        return False

    stop_event = asyncio.Event()
    loop_task = asyncio.create_task(
        ml_runtime.research_loop(source, notify, control_flag, stop_event=stop_event)
    )
    try:
        assert await asyncio.wait_for(asyncio.to_thread(started.wait), timeout=2)
        stop_event.set()
        release.set()
        await asyncio.wait_for(loop_task, timeout=3)
    finally:
        release.set()
        if not loop_task.done():
            loop_task.cancel()
            await asyncio.gather(loop_task, return_exceptions=True)

    assert finished.is_set()
    assert reader.rpc.closed is True
    assert ml_runtime.LEARNING_RUNTIME["state"] == "stopped"


@pytest.mark.asyncio
async def test_restart_does_not_launch_heavy_maintenance_on_first_loop(tmp_path, monkeypatch):
    import json

    from haise_hunter import ml_paths, ml_samples

    lab = tmp_path / "ml-lab"
    lab.mkdir()
    (lab / "latest.json").write_text(json.dumps({}), encoding="utf-8")
    source = (tmp_path / "source.db").resolve()
    source.touch()
    monkeypatch.setattr(ml_runtime, "LAB", lab)
    monkeypatch.setattr(ml_paths, "research_database_path", lambda: source)
    monkeypatch.setattr(
        ml_runtime,
        "load_json",
        lambda path, default=None: (
            {"status": "rejected", "run": "test"}
            if path.name == "serving.json"
            else (default or {})
        ),
    )
    monkeypatch.setattr(ml_runtime, "tick", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(ml_runtime, "status", lambda: {"experiment": {"run": "test"}})
    monkeypatch.setattr(ml_runtime, "message", lambda *_args, **_kwargs: "status")
    monkeypatch.setattr(ml_runtime, "_resource_deferral_is_persisted", lambda: False)
    monkeypatch.setattr(ml_runtime.time, "monotonic", lambda: 1000.0)

    class Rpc:
        async def aclose(self):
            return None

    class Reader:
        rpc = Rpc()

    monkeypatch.setattr(ml_samples, "public_reader", Reader)

    async def sample(_reader, _path):
        return None

    async def notify(_message, _dedupe_key):
        return True

    async def control_flag(_key):
        return False

    async def stop_after_one_loop(event, _timeout):
        event.set()
        return True

    async def unexpected_training_process(*_args, **_kwargs):
        raise AssertionError("heavy training must not start immediately after restart")

    monkeypatch.setattr(ml_samples, "sample", sample)
    monkeypatch.setattr(ml_runtime, "_wait_for_stop_or_timeout", stop_after_one_loop)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", unexpected_training_process)
    stop_event = asyncio.Event()

    await asyncio.wait_for(
        ml_runtime.research_loop(source, notify, control_flag, stop_event=stop_event),
        timeout=2,
    )

    assert ml_runtime.LEARNING_RUNTIME["state"] == "stopped"
