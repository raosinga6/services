"""
Unit tests for Order Ingestion Service.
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
)


@pytest.fixture
def mock_event_hub():
    with patch("main.event_hub_producer", new_callable=AsyncMock) as mock:
        yield mock


@pytest.fixture
def client(mock_event_hub):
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


class TestOrderGeneration:
    def test_generate_single_order(self, client, mock_event_hub):
        mock_event_hub.send_batch = AsyncMock()
        
        response = client.post("/orders/generate")
        assert response.status_code == 200
        data = response.json()
        assert "orderId" in data
        assert data["status"] == "published"
        
        mock_event_hub.send_batch.assert_called_once()

    def test_generate_single_order_mock_mode(self, client):
        import main
        original_producer = main.event_hub_producer
        main.event_hub_producer = None
        
        try:
            response = client.post("/orders/generate")
            assert response.status_code == 200
            data = response.json()
            assert "orderId" in data
            assert data["status"] == "mock_published"
        finally:
            main.event_hub_producer = original_producer


class TestOrderModels:
    def test_create_random_order(self):
        from main import generate_random_order
        
        order = generate_random_order()
        
        assert isinstance(order, CreateOrderRequest)
        assert order.customer_id is not None
        assert len(order.items) >= 1
        assert len(order.items) <= 5
        assert order.shipping_address is not None
        assert order.payment_method_id is not None
        
        total = sum(item.line_total for item in order.items)
        assert total > 0

    def test_order_item_line_total(self):
        item = OrderItem(
            product_id=uuid4(),
            product_name="Test",
            quantity=3,
            unit_price=Decimal("10.00"),
            currency=Currency.USD,
        )
        assert item.line_total == Decimal("30.00")


class TestPrometheusMetrics:
    def test_prometheus_endpoint(self, client):
        response = client.get("/prometheus")
        assert response.status_code == 200
        assert "orders_generated_total" in response.text
        assert "orders_published_total" in response.text


if __name__ == "__main__":
    pytest.main([__file__, "-v"])