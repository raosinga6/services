"""
Unit tests for shared models.
"""
import pytest
from decimal import Decimal
from uuid import uuid4

from shared.models import (
    OrderItem,
    Address,
    CreateOrderRequest,
    OrderStatus,
    PaymentStatus,
    PaymentMethod,
    Currency,
    OrderCreatedEvent,
    PaymentCompletedEvent,
)


class TestOrderItem:
    def test_order_item_creation(self):
        item = OrderItem(
            product_id=uuid4(),
            product_name="Test Product",
            quantity=2,
            unit_price=Decimal("29.99"),
            currency=Currency.USD,
        )
        assert item.quantity == 2
        assert item.unit_price == Decimal("29.99")
        assert item.line_total == Decimal("59.98")

    def test_order_item_invalid_quantity(self):
        with pytest.raises(ValueError):
            OrderItem(
                product_id=uuid4(),
                product_name="Test Product",
                quantity=0,
                unit_price=Decimal("29.99"),
            )

    def test_order_item_invalid_price(self):
        with pytest.raises(ValueError):
            OrderItem(
                product_id=uuid4(),
                product_name="Test Product",
                quantity=1,
                unit_price=Decimal("-10.00"),
            )


class TestAddress:
    def test_address_creation(self):
        address = Address(
            street="123 Main St",
            city="New York",
            state="NY",
            postal_code="10001",
            country="US",
        )
        assert address.street == "123 Main St"
        assert address.country == "US"

    def test_address_invalid_country(self):
        with pytest.raises(ValueError):
            Address(
                street="123 Main St",
                city="New York",
                state="NY",
                postal_code="10001",
                country="USA",
            )


class TestCreateOrderRequest:
    def test_create_order_request(self):
        order = CreateOrderRequest(
            customer_id=uuid4(),
            items=[
                OrderItem(
                    product_id=uuid4(),
                    product_name="Test Product",
                    quantity=1,
                    unit_price=Decimal("29.99"),
                )
            ],
            shipping_address=Address(
                street="123 Main St",
                city="New York",
                state="NY",
                postal_code="10001",
                country="US",
            ),
            payment_method_id=uuid4(),
        )
        assert len(order.items) == 1
        assert order.customer_id is not None


class TestEnums:
    def test_order_status_values(self):
        assert OrderStatus.PENDING.value == "pending"
        assert OrderStatus.CONFIRMED.value == "confirmed"
        assert OrderStatus.CANCELLED.value == "cancelled"

    def test_payment_status_values(self):
        assert PaymentStatus.PENDING.value == "pending"
        assert PaymentStatus.CAPTURED.value == "captured"
        assert PaymentStatus.REFUNDED.value == "refunded"

    def test_payment_method_values(self):
        assert PaymentMethod.CREDIT_CARD.value == "credit_card"
        assert PaymentMethod.DIGITAL_WALLET.value == "digital_wallet"

    def test_currency_values(self):
        assert Currency.USD.value == "USD"
        assert Currency.EUR.value == "EUR"


class TestEvents:
    def test_order_created_event(self):
        order = CreateOrderRequest(
            customer_id=uuid4(),
            items=[
                OrderItem(
                    product_id=uuid4(),
                    product_name="Test Product",
                    quantity=1,
                    unit_price=Decimal("29.99"),
                )
            ],
            shipping_address=Address(
                street="123 Main St",
                city="New York",
                state="NY",
                postal_code="10001",
                country="US",
            ),
            payment_method_id=uuid4(),
        )
        
        event = OrderCreatedEvent(payload=order)
        
        assert event.event_type == "OrderCreated"
        assert event.source == "order-ingestion-service"
        assert event.version == "1.0"
        assert event.payload == order

    def test_payment_completed_event(self):
        event = PaymentCompletedEvent(
            correlation_id=uuid4(),
            payload={
                "orderId": str(uuid4()),
                "paymentId": str(uuid4()),
                "amount": 99.99,
                "currency": "USD",
                "status": "succeeded",
                "processedAt": "2024-01-01T00:00:00Z",
                "paymentMethod": "credit_card",
                "transactionId": "txn_123456",
                "idempotencyKey": str(uuid4()),
            }
        )
        
        assert event.event_type == "PaymentCompleted"
        assert event.source == "payment-processing-service"