"""
Unit tests for Payment Processing Service.
"""
import pytest
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

from fastapi.testclient import TestClient

from shared.models import (
    PaymentMethod,
    Currency,
    PaymentStatus,
    PaymentCompletedEvent,
    PaymentFailedEvent,
)


@pytest.fixture
def mock_cosmos():
    with patch("main.payments_container", new_callable=AsyncMock) as mock:
        yield mock


@pytest.fixture
def mock_event_hub():
    with patch("main.event_hub_producer", new_callable=AsyncMock) as mock:
        yield mock


@pytest.fixture
def client(mock_cosmos, mock_event_hub):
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


class TestPaymentProcessing:
    def test_process_payment_success(self, client, mock_cosmos, mock_event_hub):
        from main import ProcessPaymentRequest
        
        mock_cosmos.query_items.return_value = AsyncMock(__aiter__=AsyncMock(return_value=iter([])))
        mock_cosmos.upsert_item = AsyncMock()
        mock_event_hub.send_batch = AsyncMock()
        
        payment_request = ProcessPaymentRequest(
            order_id=uuid4(),
            amount=Decimal("99.99"),
            currency=Currency.USD,
            payment_method=PaymentMethod.CREDIT_CARD,
            idempotency_key=uuid4(),
        )
        
        response = client.post(
            "/payments",
            json=payment_request.model_dump(mode="json"),
            headers={"Idempotency-Key": str(payment_request.idempotency_key)},
        )
        
        assert response.status_code == 200
        data = response.json()
        assert data["status"] in ["captured", "failed"]
        assert data["amount"] == "99.99"
        assert data["currency"] == "USD"
        assert "paymentId" in data
        assert "transactionId" in data or data["transactionId"] is None
        
        mock_cosmos.upsert_item.assert_called()
        mock_event_hub.send_batch.assert_called()

    def test_process_payment_idempotent(self, client, mock_cosmos, mock_event_hub):
        from main import ProcessPaymentRequest
        
        existing_payment = {
            "paymentId": str(uuid4()),
            "orderId": str(uuid4()),
            "amount": "99.99",
            "currency": "USD",
            "status": "captured",
            "paymentMethod": "credit_card",
            "transactionId": "txn_123456",
            "idempotencyKey": str(uuid4()),
            "authorizedAt": "2024-01-01T00:00:00Z",
            "capturedAt": "2024-01-01T00:00:00Z",
            "createdAt": "2024-01-01T00:00:00Z",
        }
        
        mock_cosmos.query_items.return_value = AsyncMock(__aiter__=AsyncMock(return_value=iter([existing_payment])))
        
        idempotency_key = uuid4()
        payment_request = ProcessPaymentRequest(
            order_id=uuid4(),
            amount=Decimal("99.99"),
            currency=Currency.USD,
            payment_method=PaymentMethod.CREDIT_CARD,
            idempotency_key=idempotency_key,
        )
        
        response = client.post(
            "/payments",
            json=payment_request.model_dump(mode="json"),
            headers={"Idempotency-Key": str(idempotency_key)},
        )
        
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "captured"
        assert data["transactionId"] == "txn_123456"
        
        mock_cosmos.upsert_item.assert_not_called()
        mock_event_hub.send_batch.assert_not_called()

    def test_get_payment(self, client, mock_cosmos):
        payment_id = uuid4()
        mock_payment = {
            "paymentId": str(payment_id),
            "orderId": str(uuid4()),
            "amount": "99.99",
            "currency": "USD",
            "status": "captured",
            "paymentMethod": "credit_card",
            "transactionId": "txn_123456",
            "authorizedAt": "2024-01-01T00:00:00Z",
            "capturedAt": "2024-01-01T00:00:00Z",
            "createdAt": "2024-01-01T00:00:00Z",
        }
        mock_cosmos.read_item = AsyncMock(return_value=mock_payment)
        
        response = client.get(f"/payments/{payment_id}")
        
        assert response.status_code == 200
        data = response.json()
        assert data["paymentId"] == str(payment_id)
        assert data["status"] == "captured"

    def test_get_payment_not_found(self, client, mock_cosmos):
        from azure.cosmos.exceptions import CosmosHttpResponseError
        
        mock_cosmos.read_item = AsyncMock(side_effect=CosmosHttpResponseError(status_code=404))
        
        response = client.get(f"/payments/{uuid4()}")
        
        assert response.status_code == 404


class TestPrometheusMetrics:
    def test_prometheus_endpoint(self, client):
        response = client.get("/prometheus")
        assert response.status_code == 200
        assert "payments_processed_total" in response.text
        assert "payments_succeeded_total" in response.text
        assert "payments_failed_total" in response.text
        assert "payments_idempotent_total" in response.text


if __name__ == "__main__":
    pytest.main([__file__, "-v"])