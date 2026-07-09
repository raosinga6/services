"""
Payment Processing Service - Processes payments with idempotency guarantee.
Consumes payment events, processes them, and publishes results.
"""
import asyncio
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal
from typing import Optional

import structlog
from azure.cosmos.aio import CosmosClient
from azure.cosmos.exceptions import CosmosHttpResponseError
from azure.eventhub.aio import EventHubProducerClient, EventHubConsumerClient
from azure.eventhub import EventData
from azure.identity.aio import DefaultAzureCredential
from fastapi import FastAPI, HTTPException, Header
from fastapi.responses import PlainTextResponse
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.instrumentation.azure_sdk import AzureSDKInstrumentor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from pydantic import BaseModel, Field
from prometheus_client import Counter, Histogram, Gauge, generate_latest
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from shared.models import (
    PaymentRequest,
    PaymentResponse,
    PaymentCompletedEvent,
    PaymentFailedEvent,
    PaymentStatus,
    PaymentMethod,
    Currency,
    HealthResponse,
    MetricsResponse,
)

logger = structlog.get_logger()

tracer = trace.get_tracer(__name__)

PAYMENTS_PROCESSED = Counter("payments_processed_total", "Total payments processed")
PAYMENTS_SUCCEEDED = Counter("payments_succeeded_total", "Total payments succeeded")
PAYMENTS_FAILED = Counter("payments_failed_total", "Total payments failed")
PAYMENTS_IDEMPOTENT = Counter("payments_idempotent_total", "Total idempotent payment requests")
PROCESS_LATENCY = Histogram("payment_process_latency_seconds", "Payment processing latency")
ACTIVE_CONSUMERS = Gauge("active_payment_consumers", "Number of active payment consumers")

EVENT_HUB_NAMESPACE = os.getenv("EVENT_HUB_NAMESPACE", "")
EVENT_HUB_NAME = os.getenv("EVENT_HUB_NAME", "payments")
CONSUMER_GROUP = os.getenv("EVENT_HUB_CONSUMER_GROUP", "payment-processing")
COSMOS_ENDPOINT = os.getenv("COSMOS_ENDPOINT", "")
COSMOS_DATABASE = os.getenv("COSMOS_DATABASE", "order-processing-db")
COSMOS_PAYMENTS_CONTAINER = os.getenv("COSMOS_PAYMENTS_CONTAINER", "payments")
COSMOS_KEY = os.getenv("COSMOS_KEY", "")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")

cosmos_client: CosmosClient | None = None
payments_container = None
event_hub_producer: EventHubProducerClient | None = None
consumer_client: EventHubConsumerClient | None = None
consumer_task: asyncio.Task | None = None


class ProcessPaymentRequest(BaseModel):
    order_id: uuid.UUID
    amount: Decimal = Field(..., ge=0.01, decimal_places=2)
    currency: Currency
    payment_method: PaymentMethod
    idempotency_key: uuid.UUID
    metadata: Optional[dict] = None


async def check_idempotency(idempotency_key: uuid.UUID) -> Optional[dict]:
    """Check if payment with this idempotency key already exists."""
    global payments_container
    
    if payments_container is None:
        return None
    
    query = "SELECT * FROM c WHERE c.idempotencyKey = @key"
    parameters = [{"name": "@key", "value": str(idempotency_key)}]
    
    items = []
    async for item in payments_container.query_items(
        query=query,
        parameters=parameters,
        partition_key=str(idempotency_key),
    ):
        items.append(item)
    
    return items[0] if items else None


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=0.1, min=0.1, max=2),
    retry=retry_if_exception_type(Exception),
)
async def store_payment_in_cosmos(payment_doc: dict) -> dict:
    """Store payment in Cosmos DB with retry logic."""
    global payments_container
    
    if payments_container is None:
        raise RuntimeError("Cosmos DB container not initialized")
    
    await payments_container.upsert_item(payment_doc)
    return payment_doc


async def simulate_payment_processing(
    payment_request: ProcessPaymentRequest,
) -> tuple[bool, Optional[str], Optional[str]]:
    """
    Simulate payment processing.
    Returns: (success, transaction_id, failure_reason)
    """
    await asyncio.sleep(0.05)
    
    import random
    success = random.random() > 0.05
    
    if success:
        transaction_id = f"txn_{uuid.uuid4().hex[:16]}"
        return True, transaction_id, None
    else:
        failure_reasons = [
            "Insufficient funds",
            "Card declined",
            "Expired card",
            "Invalid CVV",
            "Suspected fraud",
        ]
        return False, None, random.choice(failure_reasons)


async def process_payment(payment_request: ProcessPaymentRequest) -> PaymentResponse:
    """Process a payment with idempotency guarantee."""
    with tracer.start_as_current_span("process_payment") as span:
        span.set_attribute("payment.idempotency_key", str(payment_request.idempotency_key))
        span.set_attribute("payment.order_id", str(payment_request.order_id))
        span.set_attribute("payment.amount", float(payment_request.amount))
        
        existing = await check_idempotency(payment_request.idempotency_key)
        if existing:
            PAYMENTS_IDEMPOTENT.inc()
            logger.info("Idempotent payment request", idempotency_key=str(payment_request.idempotency_key))
            span.set_attribute("payment.idempotent", True)
            
            return PaymentResponse(
                payment_id=uuid.UUID(existing["paymentId"]),
                order_id=payment_request.order_id,
                status=PaymentStatus(existing["status"]),
                amount=Decimal(str(existing["amount"])),
                currency=Currency(existing["currency"]),
                payment_method=PaymentMethod(existing["paymentMethod"]),
                transaction_id=existing.get("transactionId"),
                authorized_at=existing.get("authorizedAt"),
                captured_at=existing.get("capturedAt"),
                created_at=datetime.fromisoformat(existing["createdAt"]),
            )
        
        success, transaction_id, failure_reason = await simulate_payment_processing(payment_request)
        
        payment_id = uuid.uuid4()
        now = datetime.now(timezone.utc)
        
        if success:
            status = PaymentStatus.CAPTURED
            PAYMENTS_SUCCEEDED.inc()
            
            payment_doc = {
                "id": str(payment_id),
                "paymentId": str(payment_id),
                "orderId": str(payment_request.order_id),
                "customerId": str(uuid.uuid4()),
                "amount": float(payment_request.amount),
                "currency": payment_request.currency.value,
                "status": status.value,
                "paymentMethod": payment_request.payment_method.value,
                "authorizationCode": f"AUTH{uuid.uuid4().hex[:8].upper()}",
                "transactionId": transaction_id,
                "idempotencyKey": str(payment_request.idempotency_key),
                "failureReason": None,
                "failureCode": None,
                "retryCount": 0,
                "maxRetries": 3,
                "nextRetryAt": None,
                "createdAt": now.isoformat(),
                "updatedAt": now.isoformat(),
                "authorizedAt": now.isoformat(),
                "capturedAt": now.isoformat(),
                "failedAt": None,
                "refundedAt": None,
                "version": 1,
            }
            
            await store_payment_in_cosmos(payment_doc)
            
            completed_event = PaymentCompletedEvent(
                correlation_id=uuid.uuid4(),
                payload={
                    "orderId": str(payment_request.order_id),
                    "paymentId": str(payment_id),
                    "amount": float(payment_request.amount),
                    "currency": payment_request.currency.value,
                    "status": status.value,
                    "processedAt": now.isoformat(),
                    "paymentMethod": payment_request.payment_method.value,
                    "transactionId": transaction_id,
                    "idempotencyKey": str(payment_request.idempotency_key),
                }
            )
            
            if event_hub_producer:
                event_data = EventData(
                    body=completed_event.model_dump_json().encode("utf-8"),
                )
                event_data.properties = {
                    "eventType": completed_event.event_type,
                    "eventId": str(completed_event.event_id),
                    "correlationId": str(completed_event.correlation_id),
                    "source": completed_event.source,
                }
                await event_hub_producer.send_batch([event_data])
            
            PAYMENTS_PROCESSED.inc()
            logger.info("Payment succeeded", payment_id=str(payment_id), transaction_id=transaction_id)
            
        else:
            status = PaymentStatus.FAILED
            PAYMENTS_FAILED.inc()
            
            payment_doc = {
                "id": str(payment_id),
                "paymentId": str(payment_id),
                "orderId": str(payment_request.order_id),
                "customerId": str(uuid.uuid4()),
                "amount": float(payment_request.amount),
                "currency": payment_request.currency.value,
                "status": status.value,
                "paymentMethod": payment_request.payment_method.value,
                "authorizationCode": None,
                "transactionId": None,
                "idempotencyKey": str(payment_request.idempotency_key),
                "failureReason": failure_reason,
                "failureCode": "PAYMENT_DECLINED",
                "retryCount": 0,
                "maxRetries": 3,
                "nextRetryAt": None,
                "createdAt": now.isoformat(),
                "updatedAt": now.isoformat(),
                "authorizedAt": None,
                "capturedAt": None,
                "failedAt": now.isoformat(),
                "refundedAt": None,
                "version": 1,
            }
            
            await store_payment_in_cosmos(payment_doc)
            
            failed_event = PaymentFailedEvent(
                correlation_id=uuid.uuid4(),
                payload={
                    "orderId": str(payment_request.order_id),
                    "paymentId": str(payment_id),
                    "failureReason": failure_reason,
                    "failureCode": "PAYMENT_DECLINED",
                    "retryable": True,
                    "retryAt": (now.replace(second=now.second + 30)).isoformat(),
                    "idempotencyKey": str(payment_request.idempotency_key),
                }
            )
            
            if event_hub_producer:
                event_data = EventData(
                    body=failed_event.model_dump_json().encode("utf-8"),
                )
                event_data.properties = {
                    "eventType": failed_event.event_type,
                    "eventId": str(failed_event.event_id),
                    "correlationId": str(failed_event.correlation_id),
                    "source": failed_event.source,
                }
                await event_hub_producer.send_batch([event_data])
            
            PAYMENTS_PROCESSED.inc()
            logger.warning("Payment failed", payment_id=str(payment_id), reason=failure_reason)
        
        return PaymentResponse(
            payment_id=payment_id,
            order_id=payment_request.order_id,
            status=status,
            amount=payment_request.amount,
            currency=payment_request.currency,
            payment_method=payment_request.payment_method,
            transaction_id=transaction_id,
            authorized_at=now if success else None,
            captured_at=now if success else None,
            created_at=now,
        )


async def on_payment_event_batch(partition_context, events):
    """Callback for processing payment event batches."""
    for event in events:
        try:
            import json
            event_body = json.loads(event.data.body_as_str())
            
            if "payload" in event_body:
                payload = event_body["payload"]
                payment_request = ProcessPaymentRequest(
                    order_id=uuid.UUID(payload["orderId"]),
                    amount=Decimal(str(payload["amount"])),
                    currency=Currency(payload["currency"]),
                    payment_method=PaymentMethod(payload["paymentMethod"]),
                    idempotency_key=uuid.UUID(payload["idempotencyKey"]),
                )
                await process_payment(payment_request)
        except Exception as e:
            logger.error("Error processing payment event", error=str(e))
    
    await partition_context.update_checkpoint()


async def payment_consumer_worker(worker_id: int) -> None:
    """Worker that consumes payment events from Event Hub."""
    global consumer_client
    
    logger.info("Payment consumer started", worker_id=worker_id)
    ACTIVE_CONSUMERS.inc()
    
    try:
        if EVENT_HUB_NAMESPACE:
            credential = DefaultAzureCredential()
            consumer_client = EventHubConsumerClient(
                fully_qualified_namespace=EVENT_HUB_NAMESPACE,
                eventhub_name=EVENT_HUB_NAME,
                consumer_group=CONSUMER_GROUP,
                credential=credential,
            )
            
            async with consumer_client:
                await consumer_client.receive_batch(
                    on_event_batch=on_payment_event_batch,
                    starting_position="-1",
                    max_batch_size=50,
                    max_wait_time=5,
                )
        else:
            logger.warning("EVENT_HUB_NAMESPACE not set, running in mock mode")
            while True:
                await asyncio.sleep(60)
                
    except asyncio.CancelledError:
        logger.info("Payment consumer cancelled", worker_id=worker_id)
    except Exception as e:
        logger.error("Payment consumer error", error=str(e), worker_id=worker_id)
    finally:
        ACTIVE_CONSUMERS.dec()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global cosmos_client, payments_container, event_hub_producer, consumer_task
    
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
    AzureSDKInstrumentor().instrument()
    
    logger.info("Starting Payment Processing Service")
    
    if COSMOS_ENDPOINT and COSMOS_KEY:
        cosmos_client = CosmosClient(COSMOS_ENDPOINT, COSMOS_KEY)
        database = cosmos_client.get_database_client(COSMOS_DATABASE)
        payments_container = database.get_container_client(COSMOS_PAYMENTS_CONTAINER)
        logger.info("Cosmos DB client initialized")
    else:
        logger.warning("Cosmos DB not configured, running in mock mode")
    
    if EVENT_HUB_NAMESPACE:
        credential = DefaultAzureCredential()
        event_hub_producer = EventHubProducerClient(
            fully_qualified_namespace=EVENT_HUB_NAMESPACE,
            eventhub_name=EVENT_HUB_NAME,
            credential=credential,
        )
        logger.info("Event Hub producer initialized")
    
    num_consumers = 3
    consumer_task = asyncio.create_task(
        asyncio.gather(*[
            payment_consumer_worker(i)
            for i in range(num_consumers)
        ])
    )
    
    yield
    
    logger.info("Shutting down Payment Processing Service")
    if consumer_task:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
    
    if event_hub_producer:
        await event_hub_producer.close()
    
    if cosmos_client:
        await cosmos_client.close()


app = FastAPI(
    title="Payment Processing Service",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health/live", response_class=PlainTextResponse)
async def liveness():
    return "alive"


@app.get("/health/ready", response_class=PlainTextResponse)
async def readiness():
    if payments_container is None and COSMOS_ENDPOINT:
        raise HTTPException(status_code=503, detail="Cosmos DB not initialized")
    return "ready"


@app.get("/health", response_model=HealthResponse)
async def health():
    return HealthResponse(
        status="healthy" if payments_container or not COSMOS_ENDPOINT else "degraded",
        version="1.0.0",
        timestamp=datetime.now(timezone.utc),
        checks=[
            {"name": "cosmos_db", "status": "healthy" if payments_container else "not_configured"},
            {"name": "event_hub_producer", "status": "healthy" if event_hub_producer else "not_configured"},
            {"name": "event_hub_consumer", "status": "running" if consumer_task and not consumer_task.done() else "stopped"},
        ],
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
    return PlainTextResponse(generate_latest(), media_type="text/plain")


@app.post("/payments", response_model=PaymentResponse)
async def create_payment(
    payment_request: ProcessPaymentRequest,
    x_idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
):
    """Process a payment with idempotency key from header or body."""
    if x_idempotency_key:
        payment_request.idempotency_key = uuid.UUID(x_idempotency_key)
    
    return await process_payment(payment_request)


@app.get("/payments/{payment_id}", response_model=PaymentResponse)
async def get_payment(payment_id: uuid.UUID):
    """Get payment by ID."""
    global payments_container
    
    if payments_container is None:
        raise HTTPException(status_code=503, detail="Cosmos DB not initialized")
    
    try:
        payment = await payments_container.read_item(
            item=str(payment_id),
            partition_key=str(payment_id),
        )
        return PaymentResponse(
            payment_id=uuid.UUID(payment["paymentId"]),
            order_id=uuid.UUID(payment["orderId"]),
            status=PaymentStatus(payment["status"]),
            amount=Decimal(str(payment["amount"])),
            currency=Currency(payment["currency"]),
            payment_method=PaymentMethod(payment["paymentMethod"]),
            transaction_id=payment.get("transactionId"),
            authorized_at=payment.get("authorizedAt"),
            captured_at=payment.get("capturedAt"),
            created_at=datetime.fromisoformat(payment["createdAt"]),
        )
    except CosmosHttpResponseError as e:
        if e.status_code == 404:
            raise HTTPException(status_code=404, detail="Payment not found")
        raise


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)