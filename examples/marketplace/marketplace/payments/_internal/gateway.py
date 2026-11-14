from dataclasses import dataclass


@dataclass(frozen=True)
class Charge:
    captured: bool
    reason: str | None = None


# The charges made, by idempotency key. A real gateway keeps these on its side.
_charges: dict[str, Charge] = {}


def charge(card_token: str, amount_cents: int, idempotency_key: str) -> Charge:
    # As with a real gateway, a repeated key returns the first charge's result
    # instead of charging the card again.
    if idempotency_key not in _charges:
        if card_token == "tok_declined":
            _charges[idempotency_key] = Charge(captured=False, reason="card declined")
        else:
            _charges[idempotency_key] = Charge(captured=True)
    return _charges[idempotency_key]
