"""Generate deterministic QuickCart CSV batches with deliberately injected quality problems.

batch_001: orders Jan-Oct 2026 plus all masters.
batch_002: November 2026 orders, unchanged re-sends, corrections and changed customers.
"""
import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

ORDER_COLS = ["order_id", "order_date", "customer_id", "product_id", "quantity",
              "unit_price", "discount", "channel", "city"]
CUSTOMER_COLS = ["customer_id", "customer_name", "email", "city", "customer_segment", "registration_date"]
PRODUCT_COLS = ["product_id", "product_name", "category", "brand", "list_price", "active_flag"]
PAYMENT_COLS = ["payment_id", "order_id", "payment_date", "payment_method", "payment_amount", "payment_status"]
DELIVERY_COLS = ["delivery_id", "order_id", "dispatch_date", "delivery_date", "delivery_status", "courier_partner"]

CITIES = ["Bengaluru", "Hyderabad", "Chennai", "Mumbai", "Delhi", "Pune", "Tirupati", "Kolkata"]
CITY_WEIGHTS = [45, 12, 10, 10, 9, 6, 4, 4]  # Bengaluru is the intentional hot key
SEGMENTS = ["Consumer", "Corporate", "Small Business", "Premium"]
CATEGORIES = ["Electronics", "Fashion", "Home", "Grocery", "Beauty", "Sports", "Books", "Toys"]
BRANDS = ["Acme", "Nova", "Zenith", "Orbit", "Kiran", "Lotus", "Apex", "Indus"]
CHANNELS = ["web", "mobile_app"]
METHODS = ["UPI", "CARD", "NETBANKING", "COD", "WALLET"]
COURIERS = ["BlueDart", "Delhivery", "Ecom Express", "DTDC"]


class Generator:
    def __init__(self, seed: int):
        self.rng = random.Random(seed)
        self.order_no = self.payment_no = self.delivery_no = 0

    def day(self, start: date, end: date) -> date:
        return start + timedelta(days=self.rng.randrange((end - start).days + 1))

    def customer(self, n: int) -> list:
        city = self.rng.choices(CITIES, CITY_WEIGHTS)[0]
        return [f"C{n:06d}", f"Customer {n}", f"customer{n}@example.com", city,
                self.rng.choice(SEGMENTS), self.day(date(2023, 1, 1), date(2025, 12, 31)).isoformat()]

    def orders(self, target_lines, start, end, customers, products):
        """Clean order lines: one row per (order_id, product_id)."""
        rows = []
        while len(rows) < target_lines:
            self.order_no += 1
            oid = f"O{self.order_no:08d}"
            cust = self.rng.choice(customers)
            odate = self.day(start, end).isoformat()
            channel = self.rng.choice(CHANNELS)
            for prod in self.rng.sample(products, self.rng.choices([1, 2, 3, 4], [35, 30, 23, 12])[0]):
                qty = self.rng.choices([1, 2, 3, 4, 5], [55, 22, 12, 7, 4])[0]
                price = round(float(prod[4]) * self.rng.uniform(0.92, 1.05), 2)
                disc = round(qty * price * self.rng.choice([0, 0, 0.05, 0.10, 0.15]), 2)
                rows.append([oid, odate, cust[0], prod[0], str(qty), f"{price:.2f}", f"{disc:.2f}",
                             channel, cust[3]])
        return rows

    def payments_and_deliveries(self, rows):
        totals = {}
        for r in rows:
            total, _ = totals.get(r[0], (0.0, None))
            totals[r[0]] = (total + int(r[4]) * float(r[5]) - float(r[6]), r[1])
        payments, deliveries = [], []

        def pay(oid, when, amount, status):
            self.payment_no += 1
            payments.append([f"P{self.payment_no:08d}", oid, when, self.rng.choice(METHODS),
                             f"{amount:.2f}", status])

        for oid, (total, odate) in totals.items():
            od = date.fromisoformat(odate)
            roll = self.rng.random()
            if roll < 0.02:
                pass  # no payment record at all
            elif roll < 0.03:
                pay(oid, odate, total, "PENDING")
            elif roll < 0.08:  # split tender: two successful payments
                first = round(total * 0.4, 2)
                pay(oid, odate, first, "SUCCESS")
                pay(oid, odate, round(total - first, 2), "SUCCESS")
            elif roll < 0.12:  # failed attempt followed by a retry
                pay(oid, odate, total, "FAILED")
                pay(oid, odate, total, "SUCCESS")
            else:
                pay(oid, odate, total, "SUCCESS")

            if self.rng.random() < 0.02:
                continue  # no delivery record
            self.delivery_no += 1
            dispatch = od + timedelta(days=self.rng.randint(0, 2))
            delivered = dispatch + timedelta(days=self.rng.randint(1, 7))
            status = self.rng.choices(["DELIVERED", "IN_TRANSIT", "RETURNED"], [92, 5, 3])[0]
            deliveries.append([f"D{self.delivery_no:08d}", oid, dispatch.isoformat(),
                               "" if status == "IN_TRANSIT" else delivered.isoformat(),
                               status, self.rng.choice(COURIERS)])
        return payments, deliveries

    def pick(self, rows, n):
        return self.rng.sample(range(len(rows)), min(n, len(rows)))

    def dirty_orders(self, rows):
        """Corrupt a small share of rows and append duplicates. Returns a new list."""
        out = [list(r) for r in rows]
        faults = [(2, ""), (3, ""), (0, ""), (1, "31-02-2026"), (1, "not_a_date"), (4, "-2"), (4, "0"),
                  (4, "2.5"), (4, "abc"), (5, "0"), (5, "-10.00"), (5, "N/A"), (6, "-5.00"),
                  (6, "99999999.00"), (7, "kiosk"), (2, "C999999"), (3, "PR99999")]
        per_fault = max(2, len(rows) // 2500)
        victims = self.pick(out, per_fault * len(faults))
        for i, idx in enumerate(victims):
            col, value = faults[i % len(faults)]
            out[idx][col] = value
        touched = set(victims)
        clean_idx = [i for i in range(len(out)) if i not in touched]
        # Valid but inconsistent formatting that cleansing must standardise, not reject.
        for idx in self.rng.sample(clean_idx, len(clean_idx) // 50):
            y, m, d = out[idx][1].split("-")
            out[idx][1] = f"{d}/{m}/{y}"
        for idx in self.rng.sample(clean_idx, len(clean_idx) // 40):
            out[idx][7] = self.rng.choice(["WEB", " Web ", "Mobile App", "MOBILE_APP"])
            out[idx][8] = f"  {out[idx][8].upper()} "
        exact = [list(out[i]) for i in self.rng.sample(clean_idx, len(rows) // 200)]
        conflicting = []
        for i in self.rng.sample(clean_idx, len(rows) // 500):
            copy = list(out[i])
            copy[4] = str(int(copy[4]) + 1)
            conflicting.append(copy)
        out += exact + conflicting
        out += [["O_BROKEN", "2026-03-01", "C000001"]] * 3  # truncated (malformed) CSV lines
        self.rng.shuffle(out)
        return out

    def dirty_children(self, payments, deliveries):
        for i, idx in enumerate(self.pick(payments, len(payments) // 500)):
            col, value = [(2, "2026-13-45"), (4, "abc"), (4, "-1.00"), (5, "UNKNOWN"), (1, "")][i % 5]
            payments[idx][col] = value
        payments += [list(payments[i]) for i in self.pick(payments, len(payments) // 500)]
        for i in range(40):  # payments that reference no order
            payments.append([f"PX{self.payment_no}{i:03d}", f"O9{i:07d}", "2026-05-05", "UPI",
                             "500.00", "SUCCESS"])
        delivered = [i for i, d in enumerate(deliveries) if d[3]]
        for idx in self.rng.sample(delivered, len(delivered) // 300):
            d = date.fromisoformat(deliveries[idx][2]) - timedelta(days=2)
            deliveries[idx][3] = d.isoformat()


def write(path: Path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)
    print(f"{path}: {len(rows):,} rows")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--lines", type=int, default=120_000, help="order lines in batch_001")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    g = Generator(args.seed)
    rng = g.rng
    n_customers = max(500, args.lines // 15)

    customers = [g.customer(n) for n in range(1, n_customers + 1)]
    products = []
    for n in range(1, 501):
        category = rng.choice(CATEGORIES)
        products.append([f"PR{n:05d}", f"{category} item {n}", category, rng.choice(BRANDS),
                         f"{rng.uniform(50, 5000):.2f}", rng.choices(["Y", "N"], [95, 5])[0]])

    # ---- batch_001 ----
    b1 = Path(args.out) / "batch_001"
    clean = g.orders(args.lines, date(2026, 1, 1), date(2026, 10, 31), customers, products)
    payments, deliveries = g.payments_and_deliveries(clean)
    dirty = g.dirty_orders(clean)
    g.dirty_children(payments, deliveries)

    dirty_customers = [list(c) for c in customers]
    for i in g.pick(customers, 30):
        dirty_customers[i][2] = "bad-email"
    for i in g.pick(customers, 20):
        dirty_customers[i][5] = "2025-02-30"
    dirty_customers += [list(dirty_customers[i]) for i in g.pick(customers, 25)]
    dirty_customers += [["", "No Id", "x@example.com", "Pune", "Consumer", "2024-01-01"]] * 5
    dirty_products = [list(p) for p in products]
    dirty_products += [list(products[i]) for i in g.pick(products, 5)]
    dirty_products += [["PR90001", "Broken price", "Home", "Acme", "-5", "Y"],
                       ["", "No id", "Home", "Acme", "10", "Y"]]

    write(b1 / "orders.csv", ORDER_COLS, dirty)
    write(b1 / "customers.csv", CUSTOMER_COLS, dirty_customers)
    write(b1 / "products.csv", PRODUCT_COLS, dirty_products)
    write(b1 / "payments.csv", PAYMENT_COLS, payments)
    write(b1 / "deliveries.csv", DELIVERY_COLS, deliveries)

    # ---- batch_002 ----
    b2 = Path(args.out) / "batch_002"
    changed_idx = g.pick(customers, 300)
    changes = []
    for n, i in enumerate(changed_idx):
        row = list(customers[i])
        if n % 2:
            row[3] = rng.choice([c for c in CITIES if c != row[3]])
        else:
            row[4] = rng.choice([s for s in SEGMENTS if s != row[4]])
        customers[i] = row
        changes.append(row)
    new_customers = [g.customer(n) for n in range(n_customers + 1, n_customers + 101)]
    customers += new_customers

    november = g.orders(args.lines // 15, date(2026, 11, 1), date(2026, 11, 30), customers, products)
    payments2, deliveries2 = g.payments_and_deliveries(november)
    # Only rows that appear exactly once and unmodified in batch_001 are safe to re-send/correct.
    counts = {}
    for r in dirty:
        counts[tuple(r[:1] + r[3:4])] = counts.get(tuple(r[:1] + r[3:4]), 0) + 1
    pristine = {tuple(r) for r in clean} & {tuple(r) for r in dirty}
    candidates = sorted(r for r in pristine if r[1] >= "2026-10-01" and counts[(r[0], r[3])] == 1)
    sample = rng.sample(candidates, 450)
    resent = [list(r) for r in sample[:300]]
    corrected = []
    for r in sample[300:]:
        row = list(r)
        row[4] = str(int(row[4]) + 1)
        corrected.append(row)
    batch2_orders = g.dirty_orders(november) + resent + corrected
    rng.shuffle(batch2_orders)
    g.dirty_children(payments2, deliveries2)

    write(b2 / "orders.csv", ORDER_COLS, batch2_orders)
    write(b2 / "customers.csv", CUSTOMER_COLS, changes + new_customers)
    write(b2 / "products.csv", PRODUCT_COLS, products[:20])
    write(b2 / "payments.csv", PAYMENT_COLS, payments2)
    write(b2 / "deliveries.csv", DELIVERY_COLS, deliveries2)


if __name__ == "__main__":
    main()
