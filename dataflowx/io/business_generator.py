"""
Business Data Generator

Generates simulated business/transactional data including orders, customers,
and related business events. Includes configurable anomaly injection for
testing data validation pipelines.

This generator creates realistic e-commerce style transactions that can be
joined with IoT data via device_id for analytics.
"""

import uuid
import random
import json
from datetime import datetime, timedelta
from typing import Generator, Optional, List
from dataclasses import dataclass, asdict
import pandas as pd

from dataflowx.config import batch_config, validation_config


@dataclass
class Order:
    """Represents a business order/transaction."""
    order_id: str
    customer_id: str
    device_id: Optional[str]  # Links to IoT device that initiated order
    order_amount: Optional[float]
    currency: str
    created_at: str
    updated_at: str
    status: str
    payment_method: str
    shipping_country: str
    items_count: int
    discount_applied: Optional[float]
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return asdict(self)


@dataclass
class Customer:
    """Represents a customer record."""
    customer_id: str
    email: str
    created_at: str
    country: str
    segment: str
    lifetime_value: float
    
    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return asdict(self)


class BusinessDataGenerator:
    """
    Generates simulated business transaction data with configurable anomalies.
    
    Design for scale:
    - With default settings: ~480K records/day (5K records/batch * 4 batches/hour * 24 hours)
    - Combined with IoT data reaches 5M+/day target
    - Memory efficient: generates data in streaming fashion
    
    Example usage:
        generator = BusinessDataGenerator(num_customers=10000)
        orders_df = generator.generate_orders_dataframe(batch_size=5000)
        customers_df = generator.generate_customers_dataframe(count=1000)
    """
    
    # Order statuses
    ORDER_STATUSES = ["pending", "confirmed", "processing", "shipped", "delivered", "cancelled", "refunded"]
    ORDER_STATUS_WEIGHTS = [0.10, 0.15, 0.20, 0.25, 0.25, 0.03, 0.02]
    
    # Payment methods
    PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "bank_transfer", "crypto", "apple_pay", "google_pay"]
    PAYMENT_WEIGHTS = [0.35, 0.20, 0.15, 0.10, 0.05, 0.08, 0.07]
    
    # Countries
    COUNTRIES = ["US", "CA", "UK", "DE", "FR", "AU", "JP", "BR", "IN", "MX"]
    COUNTRY_WEIGHTS = [0.40, 0.10, 0.12, 0.08, 0.06, 0.05, 0.07, 0.04, 0.05, 0.03]
    
    # Customer segments
    SEGMENTS = ["bronze", "silver", "gold", "platinum", "enterprise"]
    SEGMENT_WEIGHTS = [0.50, 0.25, 0.15, 0.07, 0.03]
    
    # Currencies by country
    CURRENCY_MAP = {
        "US": "USD", "CA": "CAD", "UK": "GBP", "DE": "EUR", "FR": "EUR",
        "AU": "AUD", "JP": "JPY", "BR": "BRL", "IN": "INR", "MX": "MXN"
    }
    
    def __init__(
        self,
        num_customers: int = 10000,
        num_iot_devices: int = batch_config.iot_devices_count,
        anomaly_rate: float = batch_config.business_anomaly_rate,
        seed: Optional[int] = None
    ):
        """
        Initialize business data generator.
        
        Args:
            num_customers: Number of unique customers to simulate
            num_iot_devices: Number of IoT devices (for linking orders)
            anomaly_rate: Probability of generating anomalous records
            seed: Random seed for reproducibility
        """
        self.num_customers = num_customers
        self.num_iot_devices = num_iot_devices
        self.anomaly_rate = anomaly_rate
        
        if seed is not None:
            random.seed(seed)
        
        # Pre-generate customer IDs
        self.customer_ids = [f"CUST-{i:08d}" for i in range(num_customers)]
        
        # Device IDs matching IoT generator format
        self.device_ids = [f"IOT-{i:06d}" for i in range(num_iot_devices)]
    
    def _generate_email(self, customer_id: str) -> str:
        """Generate a fake email for a customer."""
        domains = ["gmail.com", "yahoo.com", "outlook.com", "company.com", "business.org"]
        username = customer_id.lower().replace("-", "")
        return f"{username}@{random.choice(domains)}"
    
    def _generate_normal_order(
        self,
        customer_id: str,
        timestamp: datetime
    ) -> Order:
        """Generate a normal (non-anomalous) order."""
        # Select country and currency
        country = random.choices(self.COUNTRIES, self.COUNTRY_WEIGHTS)[0]
        currency = self.CURRENCY_MAP[country]
        
        # Order amount follows log-normal distribution (realistic for e-commerce)
        base_amount = random.lognormvariate(4.0, 1.0)  # Mean ~$55, skewed right
        order_amount = max(validation_config.order_amount_min, 
                         min(validation_config.order_amount_max, base_amount))
        
        # Items count correlates loosely with amount
        items_count = max(1, int(order_amount / 25) + random.randint(0, 3))
        
        # Discount: 20% of orders have discount
        discount_applied = None
        if random.random() < 0.20:
            discount_applied = round(random.uniform(5.0, min(30.0, order_amount * 0.3)), 2)
        
        # Device ID: 60% of orders come from IoT-connected devices
        device_id = None
        if random.random() < 0.60:
            device_id = random.choice(self.device_ids)
        
        status = random.choices(self.ORDER_STATUSES, self.ORDER_STATUS_WEIGHTS)[0]
        payment_method = random.choices(self.PAYMENT_METHODS, self.PAYMENT_WEIGHTS)[0]
        
        # Updated at is same or later than created at
        updated_offset = timedelta(hours=random.randint(0, 72))
        updated_at = timestamp + updated_offset
        
        return Order(
            order_id=f"ORD-{uuid.uuid4().hex[:12].upper()}",
            customer_id=customer_id,
            device_id=device_id,
            order_amount=round(order_amount, 2),
            currency=currency,
            created_at=timestamp.isoformat(),
            updated_at=updated_at.isoformat(),
            status=status,
            payment_method=payment_method,
            shipping_country=country,
            items_count=items_count,
            discount_applied=discount_applied
        )
    
    def _inject_order_anomaly(self, order: Order) -> Order:
        """Inject anomalies into an order for validation testing."""
        anomaly_type = random.choice([
            "negative_amount", "extreme_amount", "null_amount",
            "invalid_items", "future_date", "invalid_currency"
        ])
        
        if anomaly_type == "negative_amount":
            order.order_amount = random.uniform(-1000, -1)
        elif anomaly_type == "extreme_amount":
            order.order_amount = random.uniform(150000, 1000000)
        elif anomaly_type == "null_amount":
            order.order_amount = None
        elif anomaly_type == "invalid_items":
            order.items_count = random.choice([-1, 0, 10000])
        elif anomaly_type == "future_date":
            future = datetime.utcnow() + timedelta(days=random.randint(30, 365))
            order.created_at = future.isoformat()
        elif anomaly_type == "invalid_currency":
            order.currency = random.choice(["XXX", "ZZZ", "", "INVALID"])
        
        return order
    
    def generate_order(
        self,
        timestamp: Optional[datetime] = None
    ) -> Order:
        """
        Generate a single order.
        
        Args:
            timestamp: Timestamp for the order (defaults to now)
            
        Returns:
            Order object
        """
        if timestamp is None:
            timestamp = datetime.utcnow()
        
        customer_id = random.choice(self.customer_ids)
        order = self._generate_normal_order(customer_id, timestamp)
        
        # Inject anomaly based on configured rate
        if random.random() < self.anomaly_rate:
            order = self._inject_order_anomaly(order)
        
        return order
    
    def generate_orders_batch(
        self,
        batch_size: int = batch_config.business_records_per_batch,
        start_time: Optional[datetime] = None,
        time_spread_minutes: int = 15
    ) -> Generator[Order, None, None]:
        """
        Generate a batch of orders as a generator.
        
        Args:
            batch_size: Number of orders to generate
            start_time: Starting timestamp
            time_spread_minutes: Spread orders over this time window
            
        Yields:
            Order objects
        """
        if start_time is None:
            start_time = datetime.utcnow()
        
        for _ in range(batch_size):
            time_offset = timedelta(
                seconds=random.uniform(0, time_spread_minutes * 60)
            )
            timestamp = start_time + time_offset
            yield self.generate_order(timestamp)
    
    def generate_orders_dataframe(
        self,
        batch_size: int = batch_config.business_records_per_batch,
        start_time: Optional[datetime] = None,
        time_spread_minutes: int = 15
    ) -> pd.DataFrame:
        """
        Generate orders as a Pandas DataFrame.
        
        Args:
            batch_size: Number of orders
            start_time: Starting timestamp
            time_spread_minutes: Time spread
            
        Returns:
            DataFrame with orders
        """
        orders = list(self.generate_orders_batch(batch_size, start_time, time_spread_minutes))
        return pd.DataFrame([o.to_dict() for o in orders])
    
    def generate_customer(
        self,
        customer_id: Optional[str] = None,
        created_at: Optional[datetime] = None
    ) -> Customer:
        """Generate a single customer record."""
        if customer_id is None:
            customer_id = random.choice(self.customer_ids)
        if created_at is None:
            # Customers created over last 2 years
            created_at = datetime.utcnow() - timedelta(days=random.randint(1, 730))
        
        country = random.choices(self.COUNTRIES, self.COUNTRY_WEIGHTS)[0]
        segment = random.choices(self.SEGMENTS, self.SEGMENT_WEIGHTS)[0]
        
        # Lifetime value correlates with segment
        segment_multipliers = {"bronze": 1, "silver": 3, "gold": 8, "platinum": 20, "enterprise": 50}
        base_ltv = random.lognormvariate(5.0, 1.5)
        lifetime_value = base_ltv * segment_multipliers[segment]
        
        return Customer(
            customer_id=customer_id,
            email=self._generate_email(customer_id),
            created_at=created_at.isoformat(),
            country=country,
            segment=segment,
            lifetime_value=round(lifetime_value, 2)
        )
    
    def generate_customers_dataframe(
        self,
        count: Optional[int] = None
    ) -> pd.DataFrame:
        """
        Generate customer dimension table.
        
        Args:
            count: Number of customers (defaults to num_customers)
            
        Returns:
            DataFrame with customer records
        """
        if count is None:
            count = self.num_customers
        
        customers = [
            self.generate_customer(self.customer_ids[i % len(self.customer_ids)])
            for i in range(count)
        ]
        return pd.DataFrame([c.to_dict() for c in customers])
    
    def get_orders_statistics(self, df: pd.DataFrame) -> dict:
        """
        Get statistics about generated orders.
        
        Args:
            df: DataFrame of orders
            
        Returns:
            Dictionary with order statistics
        """
        stats = {
            "total_orders": len(df),
            "unique_customers": df["customer_id"].nunique(),
            "orders_with_device": df["device_id"].notna().sum(),
            "null_amount_count": df["order_amount"].isna().sum(),
            "amount_stats": {
                "min": df["order_amount"].min(),
                "max": df["order_amount"].max(),
                "mean": df["order_amount"].mean(),
                "median": df["order_amount"].median(),
                "total": df["order_amount"].sum(),
            } if not df["order_amount"].isna().all() else None,
            "status_distribution": df["status"].value_counts().to_dict(),
            "currency_distribution": df["currency"].value_counts().to_dict(),
            "payment_method_distribution": df["payment_method"].value_counts().to_dict(),
            "anomaly_indicators": {
                "negative_amounts": len(df[df["order_amount"] < 0]),
                "extreme_amounts": len(df[df["order_amount"] > validation_config.order_amount_max]),
                "invalid_items": len(df[df["items_count"] <= 0]),
            }
        }
        return stats


if __name__ == "__main__":
    # Example usage and testing
    generator = BusinessDataGenerator(num_customers=1000, anomaly_rate=0.03, seed=42)
    
    print("Generating sample orders batch...")
    orders_df = generator.generate_orders_dataframe(batch_size=1000)
    
    print(f"\nOrders DataFrame shape: {orders_df.shape}")
    print(f"\nFirst 5 orders:\n{orders_df.head()}")
    
    stats = generator.get_orders_statistics(orders_df)
    print(f"\nOrders statistics:\n{json.dumps(stats, indent=2, default=str)}")
    
    print("\nGenerating customers...")
    customers_df = generator.generate_customers_dataframe(count=100)
    print(f"\nCustomers DataFrame shape: {customers_df.shape}")
    print(f"\nFirst 5 customers:\n{customers_df.head()}")
    
    # Demonstrate scale calculation
    print(f"\n--- Scale Calculation ---")
    print(f"Records per batch: {batch_config.business_records_per_batch:,}")
    print(f"Batches per hour: {batch_config.business_batches_per_hour}")
    print(f"Estimated daily records: {batch_config.estimated_daily_business_records:,}")
