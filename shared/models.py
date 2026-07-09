"""
Shared data models for the order processing system.
"""
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import List, Optional
from uuid import UUID, uuid4
from pydantic import BaseModel, Field, EmailStr


class OrderStatus(str, Enum):
    PENDING = "pending"
    CONFIRMED = "confirmed"
    PROCESSING = "processing"
    SHIPPED = "shipped"
    DELIVERED = "delivered"
    CANCELLED = "cancelled"
    PAYMENT_FAILED = "payment_failed"


class PaymentStatus(str, Enum):
    PENDING = "pending"
    AUTHORIZED = "authorized"
    CAPTURED = "captured"
    FAILED = "failed"
    REFUNDED = "refunded"
    PARTIALLY_REFUNDED = "partially_refunded"


class PaymentMethod(str, Enum):
    CREDIT_CARD = "credit_card"
    DEBIT_CARD = "debit_card"
    DIGITAL_WALLET = "digital_wallet"
    BANK_TRANSFER = "bank_transfer"


class Currency(str, Enum):
    USD = "USD"
    EUR = "EUR"
    GBP = "GBP"


class Address(BaseModel):
    street: str = Field(..., max_length=200)
    city: str = Field(..., max_length=100)
    state: str = Field(..., max_length=100)
    postal_code: str = Field(..., max_length=20)
    country: str = Field(..., pattern=r'^[A-Z]{2}$')


class OrderItem(BaseModel):
    product_id: UUID
    product_name: str = Field(..., max_length=200)
    quantity: int = Field(..., ge=1, le=100)
    unit_price: Decimal = Field(..., ge=0, decimal_places=2)
    currency: Currency = Currency.USD
    
    @property
    def line_total(self) -> Decimal:
        return self.unit_price * self.quantity


class CreateOrderRequest(BaseModel):
    customer_id: UUID
    items: List[OrderItem] = Field(..., min_length=1, max_length=50)
    shipping_address: Address
    payment_method_id: UUID


class OrderResponse(BaseModel):
    order_id: UUID
    customer_id: UUID
    status: OrderStatus
    items: List[OrderItem]
    total_amount: Decimal = Field(..., ge=0, decimal_places=2)
    currency: Currency
    shipping_address: Address
    payment_status: PaymentStatus
    payment_id: Optional[UUID] = None
    created_at: datetime
    updated_at: datetime
    processed_at: Optional[datetime] = None


class OrderListResponse(BaseModel):
    orders: List[OrderResponse]
    pagination: dict


class PaymentRequest(BaseModel):
    order_id: UUID
    amount: Decimal = Field(..., ge=0.01, decimal_places=2)
    currency: Currency
    payment_method: PaymentMethod
    idempotency_key: UUID
    metadata: Optional[dict] = None


class PaymentResponse(BaseModel):
    payment_id: UUID
    order_id: UUID
    status: PaymentStatus
    amount: Decimal = Field(..., ge=0, decimal_places=2)
    currency: Currency
    payment_method: PaymentMethod
    transaction_id: Optional[str] = None
    authorized_at: Optional[datetime] = None
    captured_at: Optional[datetime] = None
    created_at: datetime


class HealthResponse(BaseModel):
    status: str
    version: str
    timestamp: datetime
    checks: List[dict] = []


class MetricsResponse(BaseModel):
    orders_per_second: float
    average_latency_ms: float
    error_rate: float
    active_orders: int
    timestamp: datetime


class EventBase(BaseModel):
    event_id: UUID = Field(default_factory=uuid4)
    event_type: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    version: str = "1.0"
    source: str
    correlation_id: UUID = Field(default_factory=uuid4)


class OrderCreatedEvent(EventBase):
    event_type: str = "OrderCreated"
    source: str = "order-ingestion-service"
    payload: CreateOrderRequest


class OrderProcessedEvent(EventBase):
    event_type: str = "OrderProcessed"
    source: str = "order-processing-service"
    payload: dict


class PaymentCompletedEvent(EventBase):
    event_type: str = "PaymentCompleted"
    source: str = "payment-processing-service"
    payload: dict


class PaymentFailedEvent(EventBase):
    event_type: str = "PaymentFailed"
    source: str = "payment-processing-service"
    payload: dict