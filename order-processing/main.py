"""
Order Processing Service - Consumes order events from Event Hub, stores to Cosmos DB.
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
from azure.cosmos import PartitionKey
from azure.eventhub.aio import EventHubConsumerClient
from azure.eventhub import EventData
from azure.identity.aio import DefaultAzureCredential
from fastapi import FastAPI, HTTPException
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
    OrderCreatedEvent,
    OrderProcessedEvent,
    OrderStatus,
    PaymentStatus,
    HealthResponse,
    MetricsResponse,
)

logger = structlog.get_logger()

tracer = trace.get_tracer(__name__)

ORDERS_PROCESSED = Counter("orders_processed_total", "Total orders processed")
ORDERS_STORED = Counter("orders_stored_total", "Total orders stored in Cosmos DB")
ORDERS_FAILED = Counter("orders_failed_total", "Total orders failed to process")
PROCESS_LATENCY = Histogram("order_process_latency_seconds", "Order processing latency")
EVENT_HUB_LAG = Gauge("eventhub_consumer_lag", "Event Hub consumer lag")
ACTIVE_CONSUMERS = Gauge("active_order_consumers", "Number of active order consumers")

EVENT_HUB_NAMESPACE = os.getenv("EVENT_HUB_NAMESPACE", "")
EVENT_HUB_NAME = os.getenv("EVENT_HUB_NAME", "orders")
CONSUMER_GROUP = os.getenv("EVENT_HUB_CONSUMER_GROUP", "order-processing")
COSMOS_ENDPOINT = os.getenv("COSMOS_ENDPOINT", "")
COSMOS_DATABASE = os.getenv("COSMOS_DATABASE", "order-processing-db")
COSMOS_ORDERS_CONTAINER = os.getenv("COSMOS_ORDERS_CONTAINER", "orders")
COSMOS_KEY = os.getenv("COSMOS_KEY", "")
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")

cosmos_client: CosmosClient | None = None
orders_container = None
consumer_client: EventHubConsumerClient | None = None
consumer_task: asyncio.Task | None = None


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=0.1, min=0.1, max=2),
    retry=retry_if_exception_type(Exception),
)
async def store_order_in_cosmos(order_event: OrderCreatedEvent) -> dict:
    """Store order in Cosmos DB with retry logic."""
    global orders_container
    
    if orders_container is None:
        raise RuntimeError("Cosmos DB container not initialized")
    
    payload = order_event.payload
    total_amount = sum(item.line_total for item in payload.items)
    
    order_doc = {
        "id": str(order_event.event_id),
        "orderId": str(payload.customer_id),
        "customerId": str(payload.customer_id),
        "status": OrderStatus.PENDING.value,
        "items": [
            {
                "productId": str(item.product_id),
                "productName": item.product_name,
                "quantity": item.quantity,
                "unitPrice": float(item.unit_price),
                "currency": item.currency.value,
                "lineTotal": float(item.line_total),
            }
            for item in payload.items
        ],
        "totalAmount": float(total_amount),
        "currency": payload.currency.value,
        "shippingAddress": payload.shipping_address.model_dump(),
        "paymentMethodId": str(payload.payment_method_id),
        "paymentStatus": PaymentStatus.PENDING.value,
        "paymentId": None,
        "createdAt": order_event.timestamp.isoformat(),
        "updatedAt": datetime.now(timezone.utc).isoformat(),
        "processedAt": None,
        "shippedAt": None,
        "deliveredAt": None,
        "version": 1,
    }
    
    await orders_container.upsert_item(order_doc)
    ORDERS_STORED.inc()
    return order_doc


async def process_order_event(event_data: EventData) -> None:
    """Process a single order event from Event Hub."""
    with tracer.start_as_current_span("process_order_event") as span:
        try:
            import json
            event_body = json.loads(event_data.body_as_str())
            order_event = OrderCreatedEvent.model_validate(event_body)
            
            span.set_attribute("order.id", str(order_event.payload.customer_id))
            span.set_attribute("event.id", str(order_event.event_id))
            
            logger.info("Processing order", order_id=str(order_event.payload.customer_id))
            
            stored_order = await store_order_in_cosmos(order_event)
            
            processed_event = OrderProcessedEvent(
                correlation_id=order_event.correlation_id,
                payload={
                    "orderId": str(order_event.payload.customer_id),
                    "status": OrderStatus.CONFIRMED.value,
                    "processedAt": datetime.now(timezone.utc).isoformat(),
                    "inventoryReserved": True,
                }
            )
            
            ORDERS_PROCESSED.inc()
            logger.info("Order processed successfully", order_id=str(order_event.payload.customer_id))
            
        except Exception as e:
            ORDERS_FAILED.inc()
            logger.error("Failed to process order", error=str(e))
            span.record_exception(e)
            raise


async def on_event_batch(partition_context, events):
    """Callback for processing event batches."""
    for event in events:
        try:
            await process_order_event(event)
        except Exception as e:
            logger.error("Error processing event", error=str(e))
    
    await partition_context.update_checkpoint()


async def event_consumer_worker(worker_id: int) -> None:
    """Worker that consumes events from Event Hub."""
    global consumer_client
    
    logger.info("Event consumer started", worker_id=worker_id)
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
                    on_event_batch=on_event_batch,
                    starting_position="-1",
                    max_batch_size=100,
                    max_wait_time=5,
                )
        else:
            logger.warning("EVENT_HUB_NAMESPACE not set, running in mock mode")
            while True:
                await asyncio.sleep(60)
                
    except asyncio.CancelledError:
        logger.info("Event consumer cancelled", worker_id=worker_id)
    except Exception as e:
        logger.error("Event consumer error", error=str(e), worker_id=worker_id)
    finally:
        ACTIVE_CONSUMERS.dec()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global cosmos_client, orders_container, consumer_task
    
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
    
    logger.info("Starting Order Processing Service")
    
    if COSMOS_ENDPOINT and COSMOS_KEY:
        cosmos_client = CosmosClient(COSMOS_ENDPOINT, COSMOS_KEY)
        database = cosmos_client.get_database_client(COSMOS_DATABASE)
        orders_container = database.get_container_client(COSMOS_ORDERS_CONTAINER)
        logger.info("Cosmos DB client initialized")
    else:
        logger.warning("Cosmos DB not configured, running in mock mode")
    
    num_consumers = 4
    consumer_task = asyncio.create_task(
        asyncio.gather(*[
            event_consumer_worker(i)
            for i in range(num_consumers)
        ])
    )
    
    yield
    
    logger.info("Shutting down Order Processing Service")
    if consumer_task:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass
    
    if cosmos_client:
        await cosmos_client.close()


app = FastAPI(
    title="Order Processing Service",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health/live", response_class=PlainTextResponse)
async def liveness():
    return "alive"


@app.get("/health/ready", response_class=PlainTextResponse)
async def readiness():
    if orders_container is None and COSMOS_ENDPOINT:
        raise HTTPException(status_code=503, detail="Cosmos DB not initialized")
    return "ready"


@app.get("/health", response_model=HealthResponse)
async def health():
    return HealthResponse(
        status="healthy" if orders_container or not COSMOS_ENDPOINT else "degraded",
        version="1.0.0",
        timestamp=datetime.now(timezone.utc),
        checks=[
            {"name": "cosmos_db", "status": "healthy" if orders_container else "not_configured"},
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


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)