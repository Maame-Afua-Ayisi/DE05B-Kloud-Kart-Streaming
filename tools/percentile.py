"""Shared percentile helper for the latency and load-test summaries.

Linear interpolation between the two nearest ranks (the same method as
numpy's default), on a list that is already sorted ascending.
"""


def pct(sorted_values, p):
    """p-th percentile (0-100) of an ascending list."""
    k = (len(sorted_values) - 1) * p / 100
    f = int(k)
    c = min(f + 1, len(sorted_values) - 1)
    return sorted_values[f] + (sorted_values[c] - sorted_values[f]) * (k - f)
