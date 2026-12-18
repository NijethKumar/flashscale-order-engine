import unittest

from app.circuit_breaker import CircuitBreaker, CircuitBreakerOpenError, CircuitState


class FakeClock:
    def __init__(self, initial: float = 0.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class CircuitBreakerTests(unittest.TestCase):
    def test_state_transitions(self) -> None:
        clock = FakeClock()
        cb = CircuitBreaker(failure_threshold=2, recovery_timeout_sec=5.0, clock=clock)

        self.assertEqual(cb.state, CircuitState.CLOSED)
        cb.before_call()
        cb.record_failure()
        self.assertEqual(cb.state, CircuitState.CLOSED)

        cb.before_call()
        cb.record_failure()
        self.assertEqual(cb.state, CircuitState.OPEN)

        with self.assertRaises(CircuitBreakerOpenError):
            cb.before_call()

        # After recovery timeout, circuit enters HALF_OPEN and allows one probe
        clock.advance(5.0)
        self.assertEqual(cb.state, CircuitState.HALF_OPEN)
        cb.before_call()
        with self.assertRaises(CircuitBreakerOpenError):
            cb.before_call()

        cb.record_success()
        self.assertEqual(cb.state, CircuitState.CLOSED)

    def test_half_open_failure_reopens(self) -> None:
        clock = FakeClock()
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout_sec=3.0, clock=clock)
        cb.before_call()
        cb.record_failure()
        self.assertEqual(cb.state, CircuitState.OPEN)

        clock.advance(3.0)
        cb.before_call()
        cb.record_failure()
        self.assertEqual(cb.state, CircuitState.OPEN)


if __name__ == "__main__":
    unittest.main()
