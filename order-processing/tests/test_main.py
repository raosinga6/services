"""
Unit tests for Order Processing Service.
"""
import pytest
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

from fastapi.testclient import TestClient

from shared.models import (
    CreateOrderRequest,
    OrderItem,
    Address,
    Currency,
    OrderCreatedEvent,
    OrderStatus,
    PaymentStatus,
)


@pytest.fixture
def mock_cosmos():
    with patch("main.orders_container", new_callable=AsyncMock) as mock:
        yield mock


@pytest.fixture
def client(mock_cosmos):
    from main import app
    return TestClient(app)


class TestHealthEndpoints:
    def test_liveness(self, client):
        response = client.get("/health/live")
        assert response.status_code == 200
        assert response.text == "alive"

    def test_readiness(self, client):
        response = client.get("/health/ready")
        assert response.status_code == 200
        assert response.text == "ready"

    def test_health(self, client):
        response = client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] in ["healthy", "degraded"]
        assert data["version"] == "1.0.0"
        assert "checks" in data


class TestOrderProcessing:
    @pytest.mark.asyncio
    async def test_store_order_in_cosmos(self, mock_cosmos):
        from main import store_order_in_cosmos
        
        order = CreateOrderRequest(
            customer_id=uuid4(),
            items=[
                OrderItem(
                    product_id=uuid4(),
                    product_name="Test Product",
                    quantity=2,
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
        mock_cosmos.upsert_item = AsyncMock()
        
        result = await store_order_in_cosmos(event)
        
        assert result["orderId"] == str(order.customer_id)
        assert result["status"] == OrderStatus.PENDING.value
        assert result["paymentStatus"] == PaymentStatus.PENDING.value
        assert len(result["items"]) == 1
        assert result["totalAmount"] == Decimal("59.98")
        mock_cosmos.upsert_item.assert_called_once()


class TestPrometheusMetrics:
    def test_prometheus_endpoint(self, client):
        response = client.get("/prometheus")
        assert response.status_code == 200
        assert "orders_processed_total" in response.text
        assert "orders_stored_total" in response.text


if __name__ == "__main__":
    pytest.main([__file__, "-v"])