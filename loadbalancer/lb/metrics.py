"""Tiny Prometheus text-format exporter.

No third-party dependency: the whole surface is counters and gauges, and a
single event loop owns them.  Metric names are hard-coded at call sites so the
output stays stable for dashboards.
"""

from __future__ import annotations

from collections import defaultdict


class Metrics:
    def __init__(self) -> None:
        self._counters: dict[str, float] = defaultdict(float)
        self._gauges: dict[str, float] = {}

    def inc(self, name: str, amount: float = 1.0) -> None:
        self._counters[name] += amount

    def set(self, name: str, value: float) -> None:
        self._gauges[name] = float(value)

    def render(self) -> str:
        lines: list[str] = []
        for name in sorted(self._counters):
            lines.append(f"# TYPE {name} counter")
            lines.append(f"{name} {_num(self._counters[name])}")
        for name in sorted(self._gauges):
            lines.append(f"# TYPE {name} gauge")
            lines.append(f"{name} {_num(self._gauges[name])}")
        return "\n".join(lines) + "\n"


def _num(value: float) -> str:
    # ':g' keeps 6 significant digits, so a counter past 1e6 renders as
    # '1.23457e+06' and rate() over it is wrong.  repr() round-trips.
    return str(int(value)) if value.is_integer() else repr(value)
