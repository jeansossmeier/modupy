import pytest
from modulith.testing import ModulithTestApp


async def test_a_capturing_token_is_charged_and_captured_once_even_when_redelivered(
    marketplace: ModulithTestApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sqlalchemy import select

    from marketplace.contracts import PaymentCaptured, PaymentRequested
    from marketplace.db import engine
    from marketplace.payments._internal import gateway
    from marketplace.payments.handlers import on_payment_requested
    from marketplace.payments.tables import payment

    charges: list[tuple[str, int]] = []
    real_charge = gateway.charge

    def counting_charge(card_token: str, amount_cents: int, idempotency_key: str) -> gateway.Charge:
        charges.append((card_token, amount_cents))
        return real_charge(card_token, amount_cents, idempotency_key)

    monkeypatch.setattr(gateway, "charge", counting_charge)
    requested = PaymentRequested(order_id="o-1", amount_cents=2400, card_token="tok_visa")

    await on_payment_requested(requested)
    await on_payment_requested(requested)

    async with engine().connect() as connection:
        rows = (await connection.execute(select(payment))).all()
    assert charges == [("tok_visa", 2400)]
    assert marketplace.published_events == [PaymentCaptured(order_id="o-1", amount_cents=2400)]
    assert [(row.order_id, row.amount_cents, row.status, row.reason) for row in rows] == [
        ("o-1", 2400, "captured", None)
    ]


async def test_a_declined_token_is_recorded_and_declined_once_even_when_redelivered(
    marketplace: ModulithTestApp,
) -> None:
    from sqlalchemy import select

    from marketplace.contracts import PaymentDeclined, PaymentRequested
    from marketplace.db import engine
    from marketplace.payments.handlers import on_payment_requested
    from marketplace.payments.tables import payment

    requested = PaymentRequested(order_id="o-2", amount_cents=2400, card_token="tok_declined")

    await on_payment_requested(requested)
    await on_payment_requested(requested)

    async with engine().connect() as connection:
        rows = (await connection.execute(select(payment))).all()
    assert marketplace.published_events == [PaymentDeclined(order_id="o-2", reason="card declined")]
    assert [(row.order_id, row.status, row.reason) for row in rows] == [
        ("o-2", "declined", "card declined")
    ]


async def test_a_redelivery_after_a_failure_past_the_charge_does_not_charge_again(
    marketplace: ModulithTestApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sqlalchemy import select

    from marketplace.contracts import PaymentCaptured, PaymentRequested
    from marketplace.db import engine
    from marketplace.payments import handlers
    from marketplace.payments._internal import gateway
    from marketplace.payments.tables import payment

    real_publish = handlers.publish

    async def fail_once(event: object) -> None:
        monkeypatch.setattr(handlers, "publish", real_publish)
        raise ConnectionError("lost the database connection after the charge")

    monkeypatch.setattr(handlers, "publish", fail_once)
    requested = PaymentRequested(order_id="o-1", amount_cents=2400, card_token="tok_visa")

    with pytest.raises(ConnectionError):
        await handlers.on_payment_requested(requested)
    await handlers.on_payment_requested(requested)

    async with engine().connect() as connection:
        rows = (await connection.execute(select(payment))).all()
    assert gateway._charges == {"o-1": gateway.Charge(captured=True)}
    assert marketplace.published_events == [PaymentCaptured(order_id="o-1", amount_cents=2400)]
    assert [(row.order_id, row.status) for row in rows] == [("o-1", "captured")]


def test_the_gateway_declines_only_the_declining_token(modulith_app: ModulithTestApp) -> None:
    from marketplace.payments._internal.gateway import Charge, charge

    assert charge("tok_declined", 100, "o-1") == Charge(captured=False, reason="card declined")
    assert charge("tok_visa", 100, "o-2") == Charge(captured=True)


def test_the_gateway_answers_a_repeated_key_without_charging_again(
    modulith_app: ModulithTestApp,
) -> None:
    from marketplace.payments._internal import gateway

    first = gateway.charge("tok_visa", 100, "o-1")

    assert gateway.charge("tok_visa", 100, "o-1") == first
    assert gateway._charges == {"o-1": first}
