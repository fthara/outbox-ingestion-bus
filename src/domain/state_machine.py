from enum import StrEnum


class OrderState(StrEnum):
    NONE = "NONE"
    CREATED = "CREATED"
    AUTHORIZED = "AUTHORIZED"
    CAPTURED = "CAPTURED"
    SETTLED = "SETTLED"
    CANCELLED = "CANCELLED"
    REFUNDED = "REFUNDED"


class InvalidStateTransitionError(Exception):
    def __init__(self, current: OrderState, target: OrderState, aggregate_id: str):
        super().__init__(
            f"Invalid transition for {aggregate_id}: {current} -> {target}"
        )
        self.current = current
        self.target = target


class StaleFencingTokenError(Exception):
    def __init__(self, expected_min: int, received: int, aggregate_id: str):
        super().__init__(
            f"Zombie worker blocked for {aggregate_id}: token {received} <= current {expected_min}"
        )


# Deterministic directed transition graph (with terminal states)
ALLOWED_TRANSITIONS: dict[OrderState, set[OrderState]] = {
    OrderState.NONE: {OrderState.CREATED},
    OrderState.CREATED: {OrderState.AUTHORIZED, OrderState.CANCELLED},
    OrderState.AUTHORIZED: {OrderState.CAPTURED, OrderState.CANCELLED},
    OrderState.CAPTURED: {OrderState.SETTLED, OrderState.REFUNDED},
    OrderState.SETTLED: {OrderState.REFUNDED},
    OrderState.CANCELLED: set(),
    OrderState.REFUNDED: set(),
}


def validate_transition(
    aggregate_id: str,
    current_state: OrderState,
    target_state: OrderState,
    current_token: int,
    incoming_token: int | None = None,
) -> int:
    """
    Validates the deterministic transition and calculates the next monotonic fencing token.
    If incoming_token is provided (e.g., replay or distributed consumer), it blocks
    any stale worker (zombie writer).
    """
    if incoming_token is not None and incoming_token <= current_token:
        raise StaleFencingTokenError(current_token, incoming_token, aggregate_id)

    if target_state not in ALLOWED_TRANSITIONS[current_state]:
        raise InvalidStateTransitionError(current_state, target_state, aggregate_id)

    return incoming_token if incoming_token is not None else current_token + 1
