import unittest

from app.rate_limiter import TokenBucketRateLimiter


class FakeClock:
    def __init__(self, initial: float = 0.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class TokenBucketRateLimiterTests(unittest.TestCase):
    def test_burst_and_refill(self) -> None:
        clock = FakeClock()
        limiter = TokenBucketRateLimiter(capacity=3, refill_rate_per_sec=2.0, clock=clock)

        self.assertTrue(limiter.allow("client-a").allowed)
        self.assertTrue(limiter.allow("client-a").allowed)
        r3 = limiter.allow("client-a")
        self.assertTrue(r3.allowed)
        self.assertEqual(r3.remaining, 0)

        blocked = limiter.allow("client-a")
        self.assertFalse(blocked.allowed)
        self.assertAlmostEqual(blocked.retry_after_sec, 0.5, places=2)

        # Other keys remain isolated
        self.assertTrue(limiter.allow("client-b").allowed)

        # Advance 0.5s -> +1 token
        clock.advance(0.5)
        self.assertTrue(limiter.allow("client-a").allowed)
        self.assertFalse(limiter.allow("client-a").allowed)


if __name__ == "__main__":
    unittest.main()
