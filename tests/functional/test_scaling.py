import pytest

from tests.functional.conftest import FunctionalScaler

pytestmark = pytest.mark.functional


def test_scales_up_to_required_capacity(functional_scaler: FunctionalScaler) -> None:
    functional_scaler.set_replicas(1)
    functional_scaler.produce(30)
    functional_scaler.establish_baseline()

    completed = functional_scaler.run()

    assert completed.returncode == 0, completed.stderr
    assert "current=1 target=3" in completed.stderr
    assert functional_scaler.replica_count() == 3


def test_scales_down_one_worker(functional_scaler: FunctionalScaler) -> None:
    functional_scaler.set_replicas(3)
    functional_scaler.establish_baseline()

    completed = functional_scaler.run()

    assert completed.returncode == 0, completed.stderr
    assert "current=3 target=2" in completed.stderr
    assert functional_scaler.replica_count() == 2


def test_keeps_worker_count_in_hysteresis_band(
    functional_scaler: FunctionalScaler,
) -> None:
    functional_scaler.set_replicas(2)
    functional_scaler.produce(10)
    functional_scaler.establish_baseline()

    completed = functional_scaler.run()

    assert completed.returncode == 0, completed.stderr
    assert "current=2 target=2" in completed.stderr
    assert functional_scaler.replica_count() == 2
