import asyncio
import time


class AdaptiveAIMDRateLimiter:
    """
    Controlador de Backpressure dinâmico baseado na latência e erros (429/5xx)
    de APIs downstream.
    - Sucesso rápido (< latency_threshold_ms): aumenta janela aditivamente (+step).
    - Lentidão ou erro: reduz janela multiplicativamente (* backoff_factor).
    """

    def __init__(
        self,
        initial_rate: float = 20.0,
        min_rate: float = 1.0,
        max_rate: float = 200.0,
        additive_step: float = 2.0,
        multiplicative_factor: float = 0.5,
        latency_threshold_ms: float = 250.0,
    ):
        self.rate = initial_rate
        self.min_rate = min_rate
        self.max_rate = max_rate
        self.additive_step = additive_step
        self.multiplicative_factor = multiplicative_factor
        self.latency_threshold_ms = latency_threshold_ms

        self._tokens = initial_rate
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                elapsed = now - self._last_refill
                self._tokens = min(self.rate, self._tokens + elapsed * self.rate)
                self._last_refill = now

                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return

                wait_time = (1.0 - self._tokens) / self.rate
            await asyncio.sleep(wait_time)

    async def record_outcome(self, latency_ms: float, is_throttled_or_error: bool) -> float:
        async with self._lock:
            if is_throttled_or_error or latency_ms > self.latency_threshold_ms:
                self.rate = max(self.min_rate, self.rate * self.multiplicative_factor)
            else:
                self.rate = min(self.max_rate, self.rate + self.additive_step)
            return self.rate