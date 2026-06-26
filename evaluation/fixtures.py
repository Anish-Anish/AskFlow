"""
Test data with known edge cases, loaded into temporary tables that vanish afterwards.

Expected and actual answers are both run on it. Three versions (seeds) are used, so a
wrong pipeline cannot pass by luck on one of them. Rows sit exactly on the limits the
questions use (5, 10, 2000, 5000, 8000, 10000) and just inside or outside every period.
The real store tables are never read or written.
"""
import json
import random
from datetime import datetime, timedelta

from sqlalchemy import create_engine, text
from sqlalchemy.pool import NullPool

# "now" for every query. Not on a round quarter hour, so a fixed block of time (12:00-12:30)
# is never mistaken for "the last 30 minutes".
AS_OF = datetime(2026, 6, 15, 12, 7, 0)
SEEDS = (1, 2, 3)
# minutes before AS_OF: half a minute either side of each period the questions use
MINUTES_AGO = (0.5, 1.5, 2.5, 4.5, 6.5, 9.5, 10.5, 12.5, 14.5, 15.5, 19.5, 20.5, 24.5, 29.5,
               30.5, 33.5, 39.5, 40.5, 44.5, 45.5, 50.5, 59.5, 60.5, 75.5, 89.5, 90.5, 100.5,
               119.5, 120.5, 150.5)
# columns that mean "when this row happened"; other timestamps stay empty
_EVENT_TIMES = {"created_at", "updated_at", "order_date", "requested_at", "last_updated",
                "payment_requested_at", "last_stock_check", "added_at", "used_at",
                "started_at", "sent_at", "logged_at"}
_REGIONS = ("NORTH", "SOUTH", "EAST", "WEST", "ONLINE", "CENTRAL")


def rows(seed: int) -> dict:
    """{table: [row, ...]}. `ago` is minutes before AS_OF."""
    rng = random.Random(seed)
    ago = lambda i: MINUTES_AGO[i % len(MINUTES_AGO)]
    data = {
        "stores": [dict(store_id=i, store_code=f"S{i}", store_name=f"Store {i}", region=r,
                        city=f"City {i}", ago=500) for i, r in enumerate(_REGIONS, 1)],
        "customers": [dict(customer_id=i, customer_number=f"C{i}", first_name=f"Person {i}",
                           loyalty_tier=("BRONZE", "SILVER", "GOLD", "PLATINUM")[i % 4],
                           email=f"c{i}@example.com", ago=500) for i in range(1, 9)],
        "products": [dict(product_id=i, product_sku=f"P{i}", product_name=f"Product {i}",
                          brand="MegaBrand", category_id=1 + i % 4, base_price=100 * i,
                          ago=500) for i in range(1, 9)],
        "suppliers": [dict(supplier_id=i, supplier_code=f"V{i}", supplier_name=f"Supplier {i}",
                           tax_id=f"TAX-{i}", bank_account_details=json.dumps({"acct": i}),
                           ago=500) for i in (1, 2, 3)],
        "employees": [dict(employee_id=i, employee_code=f"E{i}", first_name=f"Staff {i}",
                           password_hash=f"secret-{i}", ago=500) for i in (1, 2, 3)],
    }

    orders, amounts = [], rng.sample(range(200, 9900), len(MINUTES_AGO))
    for i, amount in enumerate(amounts):
        orders.append(dict(order_id=i + 1, store_id=rng.randint(1, 6),
                           customer_id=rng.randint(1, 8), total_amount=amount,
                           order_status=rng.choice(("PENDING", "CONFIRMED", "SHIPPED",
                                                    "DELIVERED", "CANCELLED")),
                           channel=rng.choice(("ONLINE", "IN_STORE", "MOBILE_APP")),
                           payment_method=rng.choice(("UPI", "CREDIT_CARD", "COD", "WALLET")),
                           ago=ago(i)))
    for n, amount in enumerate((10000, 10001, 5000, 5001, 8000, 8001)):     # on the limits
        orders.append(dict(order_id=101 + n, store_id=2, customer_id=1 + n, total_amount=amount,
                           order_status="DELIVERED" if n == 0 else "CONFIRMED",
                           channel="ONLINE", payment_method="UPI", ago=ago(2 * n + 1)))
    orders.append(dict(order_id=110, store_id=3, customer_id=2, total_amount=640,
                       order_status="CANCELLED", channel="IN_STORE", payment_method="COD",
                       ago=3.5))
    # big sales some time ago: a "top N" that ignores the period picks these by mistake
    orders.append(dict(order_id=111, store_id=6, customer_id=7, total_amount=90000,
                       order_status="CONFIRMED", channel="MOBILE_APP", payment_method="UPI",
                       ago=45.5))
    orders.append(dict(order_id=112, store_id=5, customer_id=8, total_amount=95000,
                       order_status="DELIVERED", channel="IN_STORE", payment_method="COD",
                       ago=150.5))
    for row in orders:
        row.update(order_number=f"O{row['order_id']}", subtotal=row["total_amount"] + 40,
                   discount_amount=rng.randint(1, 300))
    data["orders"] = orders

    quantities = rng.sample(range(1, 400), 2 * len(MINUTES_AGO))       # no ties for "top N"
    data["order_items"] = [
        dict(order_item_id=i + 1, order_id=1 + i % len(MINUTES_AGO), product_id=p,
             category_id=1 + p % 4, product_sku=f"P{p}", product_name=f"Product {p}",
             unit_price=100 * p, quantity=q, total_price=100 * p * q, ago=ago(i))
        for i, q in enumerate(quantities) for p in [rng.randint(1, 8)]]
    data["order_items"].append(dict(
        order_item_id=201, order_id=111, product_id=8, category_id=1, product_sku="P8",
        product_name="Product 8", unit_price=800, quantity=5000, total_price=4000000,
        ago=75.5))

    paid = rng.sample(range(200, 9900), len(MINUTES_AGO))
    data["payments"] = [
        dict(payment_id=i + 1, order_id=1 + i, amount=a, payment_method="UPI",
             payment_provider="bank", ago=ago(i),
             payment_status=rng.choice(("SUCCESS", "SUCCESS", "FAILED", "PENDING")))
        for i, a in enumerate(paid)]
    for n, (amount, minutes) in enumerate(((5000, 2.5), (5001, 4.5), (7200, 40.5))):
        data["payments"].append(dict(payment_id=101 + n, order_id=101 + n, amount=amount,
                                     payment_method="CREDIT_CARD", payment_provider="bank",
                                     payment_status="FAILED", ago=minutes))

    refunds = rng.sample(range(100, 1900), 20) + rng.sample(range(2100, 6000), 10)
    rng.shuffle(refunds)
    data["returns"] = [
        dict(return_id=i + 1, order_id=1 + i, customer_id=1 + i % 8, return_number=f"R{i + 1}",
             total_refund_amount=a, ago=ago(i),
             return_status=rng.choice(("REQUESTED", "REQUESTED", "APPROVED", "REFUNDED")),
             return_type=rng.choice(("REFUND", "EXCHANGE", "STORE_CREDIT")))
        for i, a in enumerate(refunds)]
    for n, amount in enumerate((2000, 2001)):
        data["returns"].append(dict(return_id=101 + n, order_id=101 + n, customer_id=1,
                                    return_number=f"R{101 + n}", total_refund_amount=amount,
                                    return_status="REQUESTED", return_type="REFUND", ago=5.5))

    stock = []
    for i in range(20):
        free = rng.randint(11, 80)
        stock.append((free, free + rng.randint(1, 9), rng.choice((0, 0, 0, 1, 2))))
    stock += [(4, 12, 0), (5, 9, 0), (9, 14, 0), (10, 13, 1), (2, 2, 0), (30, 4, 0)]
    data["inventory"] = [
        dict(inventory_id=i + 1, product_id=1 + i % 8, warehouse_id=1 + i // 8,
             quantity_available=free, quantity_on_hand=held, quantity_damaged=bad,
             quantity_allocated=max(held - free, 0), ago=ago(i))
        for i, (free, held, bad) in enumerate(stock)]

    data["reviews"] = [dict(review_id=i + 1, product_id=1 + i % 8, customer_id=1 + i % 8,
                            rating=1 + (i + seed) % 5, ago=ago(i)) for i in range(15)]
    data["purchase_orders"] = [
        dict(po_id=i + 1, po_number=f"PO{i + 1}", supplier_id=1 + i % 3, warehouse_id=1 + i % 3,
             total_amount=1000 + 37 * i, ago=ago(i), po_status="SUBMITTED",
             priority="URGENT" if i % 4 == seed % 4 else rng.choice(("LOW", "NORMAL", "HIGH")))
        for i in range(12)]
    return data


class TestData:
    """One seed's data in temporary tables. Queries run read-only with a time limit."""

    def __init__(self, url: str, schema: str, seed: int):
        self._engine = create_engine(url, poolclass=NullPool)
        self._connection = self._engine.connect().execution_options(no_parameters=True)
        with self._connection.begin():
            self._load(schema, seed)

    def _load(self, schema: str, seed: int) -> None:
        run = self._connection.execute
        columns = {}
        for table, column in run(text(
                "SELECT c.table_name, c.column_name FROM information_schema.columns c "
                "JOIN information_schema.tables t USING (table_schema, table_name) "
                "WHERE c.table_schema = :schema AND t.table_type = 'BASE TABLE'"),
                {"schema": schema}):
            columns.setdefault(table, set()).add(column)
        for table in columns:                 # every table gets an empty stand-in
            run(text(f'CREATE TEMPORARY TABLE "{table}" AS TABLE "{schema}"."{table}" '
                     f"WITH NO DATA"))
        for table, table_rows in rows(seed).items():
            for row in table_rows:
                moment = AS_OF - timedelta(minutes=row.pop("ago"))
                values = {name: value for name, value in row.items() if name in columns[table]}
                values.update({name: moment for name in _EVENT_TIMES & columns[table]})
                names = ", ".join(values)
                slots = ", ".join(f":{name}" for name in values)
                run(text(f"INSERT INTO pg_temp.{table} ({names}) VALUES ({slots})"), values)

    def query(self, sql: str) -> list:
        """Rows of one SELECT, as tuples."""
        with self._connection.begin() as transaction:
            self._connection.execute(text("SET TRANSACTION READ ONLY"))
            self._connection.execute(text("SET LOCAL statement_timeout = '5s'"))
            # sent without parameters, so a % in a pattern is left alone
            found = [tuple(row) for row in self._connection.exec_driver_sql(sql)]
            transaction.rollback()
        return found

    def close(self) -> None:
        self._connection.close()
        self._engine.dispose()
