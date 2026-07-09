"""
Unit tests for API Gateway.
"""
import pytest
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4
from datetime import datetime, timezone, timedelta

from fastapi.testclient import TestClient
from jose import jwt

from shared.models import (
    CreateOrderRequest,
    OrderItem,
    Address,
    Currency,
    PaymentRequest,
    PaymentMethod,
    OrderStatus,
)


@pytest.fixture
def mock_http_client():
    with patch("main.http_client", new_callable=AsyncMock) as mock:
        yield mock


@pytest.fixture
def client(mock_http_client):
    from main import app
    return TestClient(app)


@pytest.fixture
def valid_token():
    from main import JWT_SECRET, JWT_ALGORITHM
    customer_id = uuid4()
    payload = {
        "sub": str(customer_id),
        "scopes": ["orders:read", "orders:write", "payments:write"],
        "iat": datetime.now(timezone.utc),
        "exp": datetime.now(timezone.utc) + timedelta(minutes=60),
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


@pytest.fixture
def auth_headers(valid_token):
    return {"Authorization": f"Bearer {valid_token}"}


class TestHealthEndpoints:
    def test_liveness(self, client):
        response = client.get("/health/live")
        assert response.status_code == 200
        assert response.text == "alive"

    def test_readiness(self, client):
        response = client.get("/health/ready")
        assert response.status_code == 200
        assert response.text == "ready"

    def test_health(self, client, mock_http_client):
        mock_http_client.get = AsyncMock(return_value=MagicMock(status_code=200))
        
        response = client.get("/health")
        assert response.status_code == 200
        data = response.json()
        assert data["status"] in ["healthy", "degraded"]
        assert data["version"] == "1.0.0"
        assert "checks" in data


class TestAuth:
    def test_create_token(self, client):
        customer_id = uuid4()
        response = client.post(
            "/auth/token",
            params={"customer_id": str(customer_id)},
        )
        assert response.status_code == 200
        data = response.json()
        assert "access_token" in data
        assert data["token_type"] == "bearer"

    def test_missing_auth(self, client):
        response = client.post("/orders", json={})
        assert response.status_code == 401

    def test_invalid_token(self, client):
        headers = {"Authorization": "Bearer invalid_token"}
        response = client.post("/orders", json={}, headers=headers)
        assert response.status_code == 401


class TestOrdersAPI:
    def test_create_order(self, client, mock_http_client, auth_headers):
        mock_http_client.post = AsyncMock(
            return_value=MagicMock(
                status_code=202,
                json=lambda: {"orderId": str(uuid4()), "status": "published"},
                raise_for_status=lambda: None,
            )
        )
        
        order_data = {
            "customerId": str(uuid4()),
            "items": [
                {
                    "productId": str(uuid4()),
                    "productName": "Test Product",
                    "quantity": 1,
                    "unitPrice": "29.99",
                    "currency": "USD",
                }
            ],
            "shippingAddress": {
                "street": "123 Main St",
                "city": "New York",
                "state": "NY",
                "postalCode": "10001",
                "country": "US",
            },
            "paymentMethodId": str(uuid4()),
        }
        
        response = client.post("/orders", json=order_data, headers=auth_headers)
        
        assert response.status_code == 202
        data = response.json()
        assert "orderId" in data
        assert data["status"] == "published"

    def test_list_orders(self, client, mock_http_client, auth_headers):
        mock_http_client.get = AsyncMock(
            return_value=MagicMock(
                status_code=200,
                json=lambda: {
                    "orders": [],
                    "pagination": {"page": 1, "pageSize": 20, "totalCount": 0, "totalPages": 0},
                },
                raise_for_status=lambda: None,
            )
        )
        
        response = client.get("/orders", headers=auth_headers)
        
        assert response.status_code == 200
        data = response.json()
        assert "orders" in data
        assert "pagination" in data


class TestPaymentsAPI:
    def test_process_payment(self, client, mock_http_client, auth_headers):
        mock_http_client.post = AsyncMock(
            return_value=MagicMock(
                status_code=200,
                json=lambda: {
                    "paymentId": str(uuid4()),
                    "orderId": str(uuid4()),
                    "status": "captured",
                    "amount": "99.99",
                    "currency": "USD",
                    "paymentMethod": "credit_card",
                    "transactionId": "txn_123456",
                    "authorizedAt": "2024-01-01T00:00:00Z",
                    "capturedAt": "2024-01-01T00:00:00Z",
                    "createdAt": "2024-01-01T00:00:00Z",
                },
                raise_for_status=lambda: None,
            )
        )
        
        payment_data = {
            "orderId": str(uuid4()),
            "amount": "99.99",
            "currency": "USD",
            "paymentMethod": "credit_card",
            "idempotencyKey": str(uuid4()),
        }
        
        response = client.post(
            "/payments",
            json=payment_data,
            headers={**auth_headers, "Idempotency-Key": str(uuid4())},
        )
        
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "captured"
        assert data["amount"] == "99.99"

    def test_get_payment(self, client, mock_http_client, auth_headers):
        payment_id = uuid4()
        mock_http_client.get = AsyncMock(
            return_value=MagicMock(
                status_code=200,
                json=lambda: {
                    "paymentId": str(payment_id),
                    "orderId": str(uuid4()),
                    "status": "captured",
                    "amount": "99.99",
                    "currency": "USD",
                    "paymentMethod": "credit_card",
                    "transactionId": "txn_123456",
                    "authorizedAt": "2024-01-01T00:00:00Z",
                    "capturedAt": "2024-01-01T00:00:00Z",
                    "createdAt": "2024-01-01T00:00:00Z",
                },
                raise_for_status=lambda: None,
            )
        )
        
        response = client.get(f"/payments/{payment_id}", headers=auth_headers)
        
        assert response.status_code == 200
        data = response.json()
        assert data["paymentId"] == str(payment_id)


class TestPrometheusMetrics:
    def test_prometheus_endpoint(self, client):
        response = client.get("/prometheus")
        assert response.status_code == 200
        assert "api_gateway_requests_total" in response.text
        assert "api_gateway_request_latency_seconds" in response.text


if __name__ == "__main__":
    pytest.main([__file__, "-v"])