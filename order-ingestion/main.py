"""
Order Ingestion Service - Generates and publishes orders to Event Hub.
Target: 10,000 orders/second.
"""
import asyncio
import os
import random
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from decimal import Decimal

import structlog
from azure.eventhub.aio import EventHubProducerClient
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
    CreateOrderRequest,
    OrderCreatedEvent,
    OrderItem,
    Address,
    Currency,
    HealthResponse,
    MetricsResponse,
    OrderStatus,
)

logger = structlog.get_logger()

tracer = trace.get_tracer(__name__)

ORDERS_GENERATED = Counter("orders_generated_total", "Total orders generated")
ORDERS_PUBLISHED = Counter("orders_published_total", "Total orders published to Event Hub")
ORDERS_FAILED = Counter("orders_failed_total", "Total orders failed to publish")
PUBLISH_LATENCY = Histogram("order_publish_latency_seconds", "Order publish latency")
ACTIVE_GENERATORS = Gauge("active_order_generators", "Number of active order generators")
ORDERS_PER_SECOND = Gauge("orders_per_second_target", "Target orders per second")

EVENT_HUB_NAMESPACE = os.getenv("EVENT_HUB_NAMESPACE", "")
EVENT_HUB_NAME = os.getenv("EVENT_HUB_NAME", "orders")
ORDERS_PER_SEC = int(os.getenv("ORDERS_PER_SEC", "10000"))
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
OTEL_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4317")

PRODUCTS = [
    {"id": uuid.UUID("11111111-1111-1111-1111-111111111111"), "name": "Wireless Headphones", "price": Decimal("99.99")},
    {"id": uuid.UUID("22222222-2222-2222-2222-222222222222"), "name": "Smart Watch", "price": Decimal("249.99")},
    {"id": uuid.UUID("33333333-3333-3333-3333-333333333333"), "name": "Laptop Stand", "price": Decimal("49.99")},
    {"id": uuid.UUID("44444444-4444-4444-4444-444444444444"), "name": "Mechanical Keyboard", "price": Decimal("129.99")},
    {"id": uuid.UUID("55555555-5555-5555-5555-555555555555"), "name": "USB-C Hub", "price": Decimal("79.99")},
    {"id": uuid.UUID("66666666-6666-6666-6666-666666666666"), "name": "Monitor Arm", "price": Decimal("149.99")},
    {"id": uuid.UUID("77777777-7777-7777-7777-777777777777"), "name": "Webcam 4K", "price": Decimal("199.99")},
    {"id": uuid.UUID("88888888-8888-8888-8888-888888888888"), "name": "Portable SSD 2TB", "price": Decimal("279.99")},
    {"id": uuid.UUID("99999999-9999-9999-9999-999999999999"), "name": "Noise Cancelling Earbuds", "price": Decimal("179.99")},
    {"id": uuid.UUID("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"), "name": "Desk Lamp RGB", "price": Decimal("59.99")},
]

CITIES = [
    ("New York", "NY", "10001", "US"),
    ("Los Angeles", "CA", "90001", "US"),
    ("Chicago", "IL", "60601", "US"),
    ("Houston", "TX", "77001", "US"),
    ("Phoenix", "AZ", "85001", "US"),
    ("Philadelphia", "PA", "19101", "US"),
    ("San Antonio", "TX", "78201", "US"),
    ("San Diego", "CA", "92101", "US"),
    ("Dallas", "TX", "75201", "US"),
    ("San Jose", "CA", "95101", "US"),
]

event_hub_producer: EventHubProducerClient | None = None
generator_task: asyncio.Task | None = None


def generate_random_order() -> CreateOrderRequest:
    """Generate a random order for testing."""
    num_items = random.randint(1, 5)
    selected_products = random.sample(PRODUCTS, num_items)
    
    items = []
    total = Decimal("0")
    for product in selected_products:
        qty = random.randint(1, 3)
        item = OrderItem(
            product_id=product["id"],
            product_name=product["name"],
            quantity=qty,
            unit_price=product["price"],
            currency=Currency.USD,
        )
        items.append(item)
        total += item.line_total
    
    city, state, postal, country = random.choice(CITIES)
    
    return CreateOrderRequest(
        customer_id=uuid.uuid4(),
        items=items,
        shipping_address=Address(
            street=f"{random.randint(1, 9999)} {random.choice(['Main St', 'Oak Ave', 'Park Blvd', 'Elm Dr', 'Cedar Ln'])}",
            city=city,
            state=state,
            postal_code=postal,
            country=country,
        ),
        payment_method_id=uuid.uuid4(),
    )


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=0.1, min=0.1, max=1),
    retry=retry_if_exception_type(Exception),
)
async def publish_order_event(order_event: OrderCreatedEvent) -> None:
    """Publish order event to Event Hub with retry logic."""
    global event_hub_producer
    
    if event_hub_producer is None:
        raise RuntimeError("Event Hub producer not initialized")
    
    event_data = EventData(
        body=order_event.model_dump_json().encode("utf-8"),
    )
    event_data.properties = {
        "eventType": order_event.event_type,
        "eventId": str(order_event.event_id),
        "correlationId": str(order_event.correlation_id),
        "source": order_event.source,
        "timestamp": order_event.timestamp.isoformat(),
    }
    
    await event_hub_producer.send_batch([event_data])
    ORDERS_PUBLISHED.inc()


async def order_generator_worker(worker_id: int, orders_per_sec: int) -> None:
    """Worker that generates orders at specified rate."""
    logger.info("Order generator started", worker_id=worker_id, rate=orders_per_sec)
    ACTIVE_GENERATORS.inc()
    ORDERS_PER_SECOND.set(orders_per_sec)
    
    interval = 1.0 / orders_per_sec if orders_per_sec > 0 else 1.0
    batch_size = max(1, orders_per_sec // 100)
    
    try:
        while True:
            start_time = asyncio.get_event_loop().time()
            
            for _ in range(batch_size):
                order_request = generate_random_order()
                order_event = OrderCreatedEvent(
                    payload=order_request,
                )
                
                with tracer.start_as_current_span("publish_order") as span:
                    span.set_attribute("order.id", str(order_request.customer_id))
                    span.set_attribute("worker.id", worker_id)
                    
                    try:
                        await publish_order_event(order_event)
                        ORDERS_GENERATED.inc()
                    except Exception as e:
                        ORDERS_FAILED.inc()
                        logger.error("Failed to publish order", error=str(e), worker_id=worker_id)
                        span.record_exception(e)
            
            elapsed = asyncio.get_event_loop().time() - start_time
            sleep_time = max(0, (batch_size * interval) - elapsed)
            if sleep_time > 0:
                await asyncio.sleep(sleep_time)
                
    except asyncio.CancelledError:
        logger.info("Order generator cancelled", worker_id=worker_id)
    finally:
        ACTIVE_GENERATORS.dec()


@asynccontextmanager
async def lifespan(app: FastAPI):
    global event_hub_producer, generator_task
    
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
    
    logger.info("Starting Order Ingestion Service", orders_per_sec=ORDERS_PER_SEC)
    
    if EVENT_HUB_NAMESPACE:
        credential = DefaultAzureCredential()
        event_hub_producer = EventHubProducerClient(
            fully_qualified_namespace=EVENT_HUB_NAMESPACE,
            eventhub_name=EVENT_HUB_NAME,
            credential=credential,
        )
        logger.info("Event Hub producer initialized")
    else:
        logger.warning("EVENT_HUB_NAMESPACE not set, running in mock mode")
    
    num_workers = max(1, ORDERS_PER_SEC // 1000)
    orders_per_worker = ORDERS_PER_SEC // num_workers
    
    generator_task = asyncio.create_task(
        asyncio.gather(*[
            order_generator_worker(i, orders_per_worker)
            for i in range(num_workers)
        ])
    )
    
    yield
    
    logger.info("Shutting down Order Ingestion Service")
    if generator_task:
        generator_task.cancel()
        try:
            await generator_task
        except asyncio.CancelledError:
            pass
    
    if event_hub_producer:
        await event_hub_producer.close()


app = FastAPI(
    title="Order Ingestion Service",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health/live", response_class=PlainTextResponse)
async def liveness():
    return "alive"


@app.get("/health/ready", response_class=PlainTextResponse)
async def readiness():
    if event_hub_producer is None and EVENT_HUB_NAMESPACE:
        raise HTTPException(status_code=503, detail="Event Hub not initialized")
    return "ready"


@app.get("/health", response_model=HealthResponse)
async def health():
    return HealthResponse(
        status="healthy" if event_hub_producer or not EVENT_HUB_NAMESPACE else "degraded",
        version="1.0.0",
        timestamp=datetime.now(timezone.utc),
        checks=[
            {"name": "event_hub", "status": "healthy" if event_hub_producer else "not_configured"},
            {"name": "generator", "status": "running" if generator_task and not generator_task.done() else "stopped"},
        ],
    )


@app.get("/metrics", response_model=MetricsResponse)
async def metrics():
    return MetricsResponse(
        orders_per_second=ORDERS_PER_SEC,
        average_latency_ms=0.0,
        error_rate=0.0,
        active_orders=0,
        timestamp=datetime.now(timezone.utc),
    )


@app.get("/prometheus")
async def prometheus_metrics():
    return PlainTextResponse(generate_latest(), media_type="text/plain")


@app.post("/orders/generate", response_model=dict)
async def generate_single_order():
    """Manually generate a single order (for testing)."""
    order_request = generate_random_order()
    order_event = OrderCreatedEvent(payload=order_request)
    
    if event_hub_producer:
        await publish_order_event(order_event)
        return {"orderId": str(order_request.customer_id), "status": "published"}
    else:
        return {"orderId": str(order_request.customer_id), "status": "mock_published"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8080)