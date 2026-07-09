"""
API Gateway - Entry point for external clients.
Routes requests to appropriate services and handles auth.
"""
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
from decimal import Decimal
from typing import Optional

import httpx
import structlog
from fastapi import FastAPI, HTTPException, Depends, Header, Request
from fastapi.responses import PlainTextResponse
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from jose import jwt, JWTError
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from pydantic import BaseModel, Field, EmailStr
from prometheus_client import Counter, Histogram, generate_latest
from fastapi.responses import Response

from shared.models import (
    CreateOrderRequest,
    OrderResponse,
    OrderListResponse,
    OrderItem,
    Address,
    Currency,
    PaymentRequest,
    PaymentResponse,
    PaymentMethod,
    PaymentStatus,
    OrderStatus,
    HealthResponse,
    MetricsResponse,
    ErrorResponse,
)

logger = structlog.get_logger()

tracer = trace.get_tracer(__name__)

REQUEST_COUNT = Counter("api_gateway_requests_total", "Total API requests", ["method", "endpoint", "status"])
REQUEST_LATENCY = Histogram("api_gateway_request_latency_seconds", "API request latency", ["method", "endpoint"])

ORDER_INGESTION_URL = os.getenv("ORDER_INGESTION_URL", "http://order-ingestion:8080")
ORDER_PROCESSING_URL = os.getenv("ORDER_PROCESSING_URL", "http://order-processing:8080")
PAYMENT_PROCESSING_URL = os.getenv("PAYMENT_PROCESSING_URL", "http://payment-processing:8080")
JWT_SECRET = os.getenv("JWT_SECRET", "CHANGE_ME_IN_PRODUCTION")
JWT_ALGORITHM = "HS256"
JWT_EXPIRATION_MINUTES = 60
API_KEY = os.getenv("API_GATEWAY_API_KEY", "CHANGE_ME_IN_PRODUCTION")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")

http_client: httpx.AsyncClient | None = None
security = HTTPBearer(auto_error=False)


class TokenData(BaseModel):
    customer_id: Optional[uuid.UUID] = None
    scopes: list[str] = []


async def verify_token(credentials: HTTPAuthorizationCredentials = Depends(security)) -> TokenData:
    if not credentials:
        raise HTTPException(status_code=401, detail="Missing authentication")
    
    try:
        payload = jwt.decode(credentials.credentials, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        customer_id = payload.get("sub")
        scopes = payload.get("scopes", [])
        
        if customer_id:
            return TokenData(customer_id=uuid.UUID(customer_id), scopes=scopes)
        return TokenData(scopes=scopes)
    except JWTError:
        raise HTTPException(status_code=401, detail="Invalid token")


async def verify_api_key(x_api_key: str = Header(None, alias="X-API-Key")):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid API key")
    return True


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    
    structlog.configure(
        wrapper_class=structlog.make_filtering_bound_logger(LOG_LEVEL),
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.JSONRenderer(),
        ],
    )
    
    trace.set_tracer_provider(TracerProvider())
    trace.get_tracer_provider().add_span_processor(
        BatchSpanProcessor(OTLPSpanExporter(endpoint=OTEL_ENDPOINT))
    )
    
    FastAPIInstrumentor.instrument_app(app)
    HTTPXClientInstrumentor().instrument()
    
    http_client = httpx.AsyncClient(timeout=30.0)
    logger.info("Starting API Gateway")
    
    yield
    
    logger.info("Shutting down API Gateway")
    if http_client:
        await http_client.aclose()


app = FastAPI(
    title="Order Processing API Gateway",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start_time = datetime.now(timezone.utc)
    response = await call_next(request)
    duration = (datetime.now(timezone.utc) - start_time).total_seconds()
    
    REQUEST_COUNT.labels(
        method=request.method,
        endpoint=request.url.path,
        status=response.status_code
    ).inc()
    REQUEST_LATENCY.labels(
        method=request.method,
        endpoint=request.url.path
    ).observe(duration)
    
    return response


@app.get("/health/live", response_class=PlainTextResponse)
async def liveness():
    return "alive"


@app.get("/health/ready", response_class=PlainTextResponse)
async def readiness():
    if http_client is None:
        raise HTTPException(status_code=503, detail="HTTP client not initialized")
    return "ready"


@app.get("/health", response_model=HealthResponse)
async def health():
    checks = []
    
    for name, url in [
        ("order-ingestion", f"{ORDER_INGESTION_URL}/health/live"),
        ("order-processing", f"{ORDER_PROCESSING_URL}/health/live"),
        ("payment-processing", f"{PAYMENT_PROCESSING_URL}/health/live"),
    ]:
        try:
            resp = await http_client.get(url, timeout=5.0)
            checks.append({"name": name, "status": "healthy" if resp.status_code == 200 else "unhealthy"})
        except Exception:
            checks.append({"name": name, "status": "unhealthy"})
    
    overall = "healthy" if all(c["status"] == "healthy" for c in checks) else "degraded"
    
    return HealthResponse(
        status=overall,
        version="1.0.0",
        timestamp=datetime.now(timezone.utc),
        checks=checks,
    )


@app.get("/metrics", response_model=MetricsResponse)
async def metrics():
    return MetricsResponse(
        orders_per_second=0.0,
        average_latency_ms=0.0,
        error_rate=0.0,
        active_orders=0,
        timestamp=datetime.now(timezone.utc),
    )


@app.get("/prometheus")
async def prometheus_metrics():
    return Response(content=generate_latest(), media_type="text/plain")


@app.post("/auth/token")
async def create_token(customer_id: uuid.UUID, scopes: list[str] = ["orders:read", "orders:write", "payments:write"]):
    """Create JWT token for a customer (for testing)."""
    now = datetime.now(timezone.utc)
    payload = {
        "sub": str(customer_id),
        "scopes": scopes,
        "iat": now,
        "exp": now + timedelta(minutes=JWT_EXPIRATION_MINUTES),
    }
    token = jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)
    return {"access_token": token, "token_type": "bearer", "expires_in": JWT_EXPIRATION_MINUTES * 60}


@app.post("/orders", response_model=dict, status_code=202)
async def create_order(
    order: CreateOrderRequest,
    token_data: TokenData = Depends(verify_token),
):
    """Create a new order."""
    with tracer.start_as_current_span("create_order") as span:
        span.set_attribute("customer.id", str(token_data.customer_id) if token_data.customer_id else "unknown")
        
        try:
            response = await http_client.post(
                f"{ORDER_INGESTION_URL}/orders/generate",
                json=order.model_dump(mode="json"),
                timeout=10.0,
            )
            response.raise_for_status()
            return response.json()
        except httpx.HTTPStatusError as e:
            raise HTTPException(status_code=e.response.status_code, detail=e.response.text)
        except httpx.RequestError as e:
            raise HTTPException(status_code=503, detail=f"Order ingestion service unavailable: {e}")


@app.get("/orders", response_model=OrderListResponse)
async def list_orders(
    customer_id: Optional[uuid.UUID] = None,
    status: Optional[OrderStatus] = None,
    page: int = 1,
    page_size: int = 20,
    start_date: Optional[datetime] = None,
    end_date: Optional[datetime] = None,
    token_data: TokenData = Depends(verify_token),
):
    """List orders for a customer."""
    target_customer = customer_id or token_data.customer_id
    if not target_customer:
        raise HTTPException(status_code=400, detail="Customer ID required")
    
    params = {
        "customerId": str(target_customer),
        "page": page,
        "pageSize": page_size,
    }
    if status:
        params["status"] = status.value
    if start_date:
        params["startDate"] = start_date.isoformat()
    if end_date:
        params["endDate"] = end_date.isoformat()
    
    try:
        response = await http_client.get(
            f"{ORDER_PROCESSING_URL}/orders",
            params=params,
            timeout=10.0,
        )
        response.raise_for_status()
        return response.json()
    except httpx.HTTPStatusError as e:
        raise HTTPException(status_code=e.response.status_code, detail=e.response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"Order processing service unavailable: {e}")


@app.get("/orders/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: uuid.UUID,
    token_data: TokenData = Depends(verify_token),
):
    """Get order by ID."""
    try:
        response = await http_client.get(
            f"{ORDER_PROCESSING_URL}/orders/{order_id}",
            timeout=10.0,
        )
        response.raise_for_status()
        return response.json()
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            raise HTTPException(status_code=404, detail="Order not found")
        raise HTTPException(status_code=e.response.status_code, detail=e.response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"Order processing service unavailable: {e}")


@app.post("/orders/{order_id}/cancel", response_model=OrderResponse)
async def cancel_order(
    order_id: uuid.UUID,
    token_data: TokenData = Depends(verify_token),
):
    """Cancel an order."""
    try:
        response = await http_client.post(
            f"{ORDER_PROCESSING_URL}/orders/{order_id}/cancel",
            timeout=10.0,
        )
        response.raise_for_status()
        return response.json()
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            raise HTTPException(status_code=404, detail="Order not found")
        raise HTTPException(status_code=e.response.status_code, detail=e.response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"Order processing service unavailable: {e}")


@app.post("/payments", response_model=PaymentResponse)
async def process_payment(
    payment: PaymentRequest,
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
    token_data: TokenData = Depends(verify_token),
):
    """Process payment for an order."""
    with tracer.start_as_current_span("process_payment") as span:
        span.set_attribute("order.id", str(payment.order_id))
        span.set_attribute("payment.idempotency_key", str(payment.idempotency_key))
        
        headers = {}
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key
        elif payment.idempotency_key:
            headers["Idempotency-Key"] = str(payment.idempotency_key)
        
        try:
            response = await http_client.post(
                f"{PAYMENT_PROCESSING_URL}/payments",
                json=payment.model_dump(mode="json"),
                headers=headers,
                timeout=30.0,
            )
            response.raise_for_status()
            return response.json()
        except httpx.HTTPStatusError as e:
            if e.response.status_code == 409:
                raise HTTPException(status_code=409, detail="Duplicate payment request")
            if e.response.status_code == 422:
                raise HTTPException(status_code=422, detail="Payment failed")
            raise HTTPException(status_code=e.response.status_code, detail=e.response.text)
        except httpx.RequestError as e:
            raise HTTPException(status_code=503, detail=f"Payment processing service unavailable: {e}")


@app.get("/payments/{payment_id}", response_model=PaymentResponse)
async def get_payment(
    payment_id: uuid.UUID,
    token_data: TokenData = Depends(verify_token),
):
    """Get payment by ID."""
    try:
        response = await http_client.get(
            f"{PAYMENT_PROCESSING_URL}/payments/{payment_id}",
            timeout=10.0,
        )
        response.raise_for_status()
        return response.json()
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            raise HTTPException(status_code=404, detail="Payment not found")
        raise HTTPException(status_code=e.response.status_code, detail=e.response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"Payment processing service unavailable: {e}")


@app.post("/payments/{payment_id}/refund", response_model=PaymentResponse)
async def refund_payment(
    payment_id: uuid.UUID,
    amount: Optional[Decimal] = None,
    reason: Optional[str] = None,
    token_data: TokenData = Depends(verify_token),
):
    """Refund a payment."""
    try:
        response = await http_client.post(
            f"{PAYMENT_PROCESSING_URL}/payments/{payment_id}/refund",
            json={"amount": float(amount) if amount else None, "reason": reason},
            timeout=30.0,
        )
        response.raise_for_status()
        return response.json()
    except httpx.HTTPStatusError as e:
        raise HTTPException(status_code=e.response.status_code, detail=e.response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"Payment processing service unavailable: {e}")


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)