import socket
import threading

import pytest

from src import machine_check
from src.machine_check import GIB, problems, round_trip, summary_lines
from src.limits import load_config


@pytest.fixture
def listener():
    """A local TCP server that accepts connections and does nothing else."""
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(64)
    stop = threading.Event()

    def accept():
        server.settimeout(0.1)
        while not stop.is_set():
            try:
                server.accept()[0].close()
            except OSError:
                pass

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    yield server.getsockname()[1]
    stop.set()
    thread.join()
    server.close()


def test_the_round_trip_is_the_fastest_new_connection(listener):
    trip = round_trip(f"http://127.0.0.1:{listener}", attempts=5, pause_s=0)
    assert trip["failures"] == 0 and "error" not in trip
    assert 0 < trip["min_ms"] <= trip["median_ms"] <= trip["max_ms"]


def test_an_unreachable_endpoint_is_recorded_not_raised():
    closed = socket.socket()
    closed.bind(("127.0.0.1", 0))
    port = closed.getsockname()[1]
    closed.close()
    trip = round_trip(f"http://127.0.0.1:{port}", attempts=3, pause_s=0, timeout_s=1)
    assert trip["failures"] == 3
    assert "min_ms" not in trip and "No connection opened" in trip["error"]


def facts(cores=16, memory_gb=32, disk_gb=100, files=524288, needed=150000, rtt=0.5):
    return {
        "cores": cores,
        "memory_bytes": memory_gb * GIB,
        "free_disk_bytes": disk_gb * GIB,
        "file_limit": files,
        "files_needed": needed,
        "round_trip": {"host": "s3.example.test", "attempts": 20, "failures": 0,
                       "min_ms": rtt, "median_ms": rtt, "max_ms": rtt},
    }


def test_a_machine_that_meets_the_recommendation_has_no_problem():
    assert problems(facts(), load_config(), "10TB") == []


def test_a_small_or_distant_machine_is_named():
    found = problems(facts(cores=2, memory_gb=4, files=1024, rtt=95.0), load_config(), "10TB")
    kinds = [kind for kind, _ in found]
    assert kinds.count("size") == 3 and kinds.count("distance") == 1
    text = " ".join(message for _, message in found)
    assert "2 cores, and the 10TB tier needs 16" in text
    assert "95.0 ms" in text


def test_memory_the_system_keeps_for_itself_is_tolerated():
    """A machine sold with 32 GB reports about 30.5 GB."""
    assert problems(facts(memory_gb=30.5), load_config(), "10TB") == []


def test_no_single_machine_can_send_the_largest_tiers():
    found = problems(facts(), load_config(), "1PB")
    assert found == [("size", "No single test machine can send the 1PB workload.")]


def test_a_container_quota_limits_the_cores(monkeypatch):
    """Docker's --cpus sets a quota. os.cpu_count() still shows the host."""
    monkeypatch.setattr(
        machine_check, "_read",
        lambda path: "200000 100000" if path == "/sys/fs/cgroup/cpu.max" else None,
    )
    assert machine_check.available_cores() <= 2


def test_the_summary_says_what_the_tier_needs():
    lines = summary_lines(facts(), load_config(), "10TB")
    assert lines[0] == "Cores: 16 (the 10TB tier needs 16)"
    assert any("0.5 ms at best" in line and "limit 10 ms" in line for line in lines)
