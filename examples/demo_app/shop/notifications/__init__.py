from fastapi import APIRouter, HTTPException
from modulith import listener
from modulith.builtin.outbox import transaction
from sqlalchemy.exc import IntegrityError

from shop.contracts.events import StockReserved
from shop.database import sessionmaker
from shop.notifications.models import Notification

router = APIRouter()


@listener
async def notify_customer(event: StockReserved) -> None:
    try:
        async with transaction(sessionmaker) as session:
            if await session.get(Notification, event.order_id) is not None:
                return
            session.add(Notification(order_id=event.order_id))
    except IntegrityError:
        # A concurrent delivery inserted the row after the check above.
        async with sessionmaker() as session:
            if await session.get(Notification, event.order_id) is None:
                raise


@router.get("/{order_id}")
async def read_notification(order_id: str) -> dict[str, str | bool]:
    async with sessionmaker() as session:
        if await session.get(Notification, order_id) is None:
            raise HTTPException(status_code=404, detail="no notification")
    return {"order_id": order_id, "notified": True}
