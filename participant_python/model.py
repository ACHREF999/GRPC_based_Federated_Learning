"""Local dataset loading and training for the Python participant.

Pure standard library, so the participant needs only the gRPC packages that the
coordinator already uses. The maths matches participant_node/model.js exactly:
full-batch gradient descent on mean squared error, starting each round from the
coordinator's global model.
"""
import csv
import math


def _number(cell, row_number, column):
    try:
        value = float(cell)
    except ValueError:
        value = math.nan
    if cell == "" or not math.isfinite(value):
        raise ValueError(f"CSV data row {row_number}, column '{column}' must be a finite number.")
    return value


def load_dataset(filename, target):
    """Return (features, x, y). Every column except the target is a feature, in header order."""
    with open(filename, newline="", encoding="utf-8-sig") as handle:
        rows = [[cell.strip() for cell in row] for row in csv.reader(handle)]
    rows = [row for row in rows if any(row)]           # skip empty lines
    if not rows:
        raise ValueError("CSV must have non-empty, unique column names.")
    headers = rows.pop(0)
    if any(not name for name in headers) or len(set(headers)) != len(headers):
        raise ValueError("CSV must have non-empty, unique column names.")
    if target not in headers:
        raise ValueError(f"Target column '{target}' is missing from the CSV.")
    if len(headers) < 2 or not rows:
        raise ValueError("CSV must contain at least one feature and one data row.")

    target_index = headers.index(target)
    features = [name for i, name in enumerate(headers) if i != target_index]
    x, y = [], []
    for row_number, row in enumerate(rows, start=1):
        if len(row) != len(headers):
            raise ValueError(f"CSV data row {row_number} has {len(row)} cells; expected {len(headers)}.")
        values = [_number(cell, row_number, headers[i]) for i, cell in enumerate(row)]
        x.append([value for i, value in enumerate(values) if i != target_index])
        y.append(values[target_index])
    return features, x, y


def _finite(values):
    return all(math.isfinite(value) for value in values)


def train(features, x, y, weights, bias, lr, epochs, heartbeat=lambda: None):
    """Run `epochs` of full-batch gradient descent and return (weights, bias, loss).

    `heartbeat` is called after every epoch (and every 4096 rows) so long rounds
    can keep the coordinator informed or be interrupted by raising.
    """
    if len(weights) != len(features):
        raise ValueError("Coordinator weights do not match the CSV feature columns.")
    if isinstance(epochs, bool) or not isinstance(epochs, int) or epochs < 1 \
            or not math.isfinite(lr) or lr <= 0:
        raise ValueError("Coordinator supplied invalid epochs or learning rate.")
    weights = [float(w) for w in weights]
    bias = float(bias)
    if not _finite(weights + [bias]):
        raise ValueError("Coordinator supplied non-finite model parameters.")

    n, d = len(x), len(weights)
    for _ in range(epochs):
        gradients = [0.0] * d
        bias_gradient = 0.0
        for row in range(n):
            xr = x[row]
            error = bias + sum(xr[c] * weights[c] for c in range(d)) - y[row]
            bias_gradient += error
            for c in range(d):
                gradients[c] += error * xr[c]
            if (row + 1) % 4096 == 0:
                heartbeat()
        step = 2 * lr / n
        try:
            weights = [weights[c] - step * gradients[c] for c in range(d)]
            bias -= step * bias_gradient
        except OverflowError:
            weights = [math.inf]
        if not _finite(weights + [bias]):
            raise ValueError("Training diverged; use a smaller learning rate.")
        heartbeat()

    try:
        loss = sum((bias + sum(x[r][c] * weights[c] for c in range(d)) - y[r]) ** 2 for r in range(n)) / n
    except OverflowError:
        loss = math.inf
    if not math.isfinite(loss):
        raise ValueError("Training loss is not finite; use a smaller learning rate.")
    return weights, bias, loss
