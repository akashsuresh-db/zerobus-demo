"""
Standalone OTel traffic simulator — runs independently of Streamlit.
Launched as a background process by start.sh so it generates telemetry
even when no browser is connected to the Streamlit app.
"""
import time, random, logging as _logging, signal, sys

_logging.basicConfig(level=_logging.INFO)

from otel_exporter import setup_providers

tp, mp, lp = setup_providers("akash-otel-app")

from opentelemetry import trace, metrics

tracer = trace.get_tracer("akash-otel-app")
meter  = metrics.get_meter("akash-otel-app")

req_counter   = meter.create_counter("http.requests.total",    unit="1")
err_counter   = meter.create_counter("http.errors.total",      unit="1")
lat_histogram = meter.create_histogram("http.request.duration", unit="ms")
active_users  = meter.create_up_down_counter("active.users",   unit="1")

app_logger = _logging.getLogger("akash-otel-app")

ENDPOINTS    = ["/api/users", "/api/orders", "/api/payments", "/api/inventory",
                "/api/reports", "/api/search", "/api/cart", "/api/checkout",
                "/api/products", "/api/auth"]
METHODS      = ["GET", "POST", "PUT", "DELETE", "PATCH"]
STATUS_CODES = [200]*60 + [201]*10 + [400]*8 + [401]*4 + [404]*8 + [500]*6 + [503]*4
SERVICES     = ["web-frontend", "api-gateway", "order-service", "payment-service", "user-service"]
DB_TABLES    = ["users", "orders", "payments", "sessions", "products", "carts"]
ERRORS       = [
    "Connection timeout after 30s", "Database deadlock detected",
    "Rate limit exceeded", "Invalid authentication token",
    "Service temporarily unavailable", "Upstream dependency failed",
    "Memory allocation failed", "Query execution timeout",
]


def simulate_one_request():
    endpoint = random.choice(ENDPOINTS)
    method   = random.choice(METHODS)
    status   = random.choice(STATUS_CODES)
    latency  = random.uniform(5, 900)
    user_id  = random.randint(1000, 99999)
    region   = random.choice(["us-west", "us-east", "eu-west", "ap-south"])
    service  = random.choice(SERVICES)

    with tracer.start_as_current_span(f"{method} {endpoint}") as span:
        span.set_attribute("http.method",       method)
        span.set_attribute("http.route",        endpoint)
        span.set_attribute("http.status_code",  status)
        span.set_attribute("enduser.id",        str(user_id))
        span.set_attribute("cloud.region",      region)
        span.set_attribute("service.component", service)

        with tracer.start_as_current_span("db.query") as db_span:
            table   = random.choice(DB_TABLES)
            db_time = random.uniform(1, 200)
            db_span.set_attribute("db.system",     "postgresql")
            db_span.set_attribute("db.table",      table)
            db_span.set_attribute("db.duration_ms", round(db_time, 2))
            if random.random() < 0.04:
                err = random.choice(ERRORS)
                db_span.set_status(trace.StatusCode.ERROR, err)
                app_logger.error("DB error on %s: %s", table, err)
            time.sleep(db_time / 1000)

        if random.random() < 0.3:
            with tracer.start_as_current_span("cache.get") as cache_span:
                cache_span.set_attribute("cache.hit", random.random() > 0.4)
                time.sleep(random.uniform(0.1, 5) / 1000)

        time.sleep(latency / 1000)

        req_counter.add(1, {"method": method, "endpoint": endpoint, "region": region})
        lat_histogram.record(latency, {"endpoint": endpoint, "service": service})

        if status >= 400:
            err_counter.add(1, {"status": str(status), "endpoint": endpoint})
            span.set_status(trace.StatusCode.ERROR, f"HTTP {status}")
            app_logger.warning("%s %s → %d  latency=%.1fms  user=%s  region=%s",
                               method, endpoint, status, latency, user_id, region)
        elif random.random() < 0.1:
            app_logger.info("%s %s → %d  latency=%.1fms  user=%s",
                            method, endpoint, status, latency, user_id)

    if random.random() < 0.05:
        event = random.choice([
            "Order placed successfully", "Payment processed",
            "User session started", "Cart updated",
            "Product search executed", "Authentication failed — invalid credentials",
            "Rate limit triggered for IP", "Cache eviction triggered",
        ])
        level = _logging.WARNING if ("failed" in event.lower() or "limit" in event.lower()) else _logging.INFO
        app_logger.log(level, "BUSINESS EVENT: %s  user=%s  service=%s", event, user_id, service)


def main():
    print("[simulator] Starting OTel traffic simulator (~3 req/sec)...", flush=True)
    time.sleep(3)   # let OTel providers warm up
    count = 0
    while True:
        try:
            simulate_one_request()
            count += 1
            if count % 50 == 0:
                print(f"[simulator] {count} requests simulated", flush=True)
        except Exception as e:
            app_logger.error("Simulator error: %s", e)
        time.sleep(random.uniform(0.2, 0.5))


if __name__ == "__main__":
    main()
