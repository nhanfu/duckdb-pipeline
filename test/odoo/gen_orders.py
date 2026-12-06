# Sinh dữ liệu bán hàng cho e2e của duck, chạy trong `odoo shell` (không phải test đơn vị).
# Biến môi trường: ODOO_N (số đơn bán), ODOO_BATCH (số đơn mỗi lần commit), ODOO_SEED.
# Đơn được xác nhận và một phần được lập hóa đơn rồi ghi sổ, để có dữ liệu cho báo cáo.
import os
import random
import time
from datetime import date, timedelta

N = int(os.environ.get("ODOO_N", "2000"))
BATCH = int(os.environ.get("ODOO_BATCH", "200"))
rnd = random.Random(int(os.environ.get("ODOO_SEED", "42")))

t0 = time.time()
env = env(user=env.ref("base.user_admin").id, context=dict(
    env.context, tracking_disable=True, mail_create_nolog=True, mail_notrack=True,
    mail_create_nosubscribe=True, mail_auto_subscribe_no_notify=True, no_reset_password=True))
Partner = env["res.partner"]
Product = env["product.product"]
Order = env["sale.order"]
Users = env["res.users"]

salesman = env.ref("sales_team.group_sale_salesman")
salespeople = []
for i in range(1, 6):
    login = f"sales{i}@duck.e2e"
    u = Users.search([("login", "=", login)], limit=1)
    if not u:
        u = Users.with_context(no_reset_password=True).create({
            "name": f"Sales {i}",
            "login": login,
            "group_ids": [(6, 0, [salesman.id, env.ref("base.group_user").id])],
        })
    salespeople.append(u)

cats = []
for i in range(1, 7):
    c = env["product.category"].search([("name", "=", f"Nhóm {i}")], limit=1)
    cats.append(c or env["product.category"].create({"name": f"Nhóm {i}"}))

products = Product.search([("default_code", "like", "E2E-%")])
if len(products) < 60:
    for i in range(60):
        products |= Product.create({
            "name": f"Sản phẩm e2e {i}",
            "default_code": f"E2E-{i:03d}",
            "type": "consu",
            "categ_id": cats[i % len(cats)].id,
            "list_price": round(rnd.uniform(5, 500), 2),
        })
partners = env["res.partner"].search([("name", "like", "Khách e2e %")])
if len(partners) < 300:
    for i in range(300):
        partners |= Partner.create({"name": f"Khách e2e {i}", "customer_rank": 1})
env.cr.commit()
print(f"master data: {len(products)} sản phẩm, {len(partners)} khách, {len(salespeople)} nhân viên ({time.time()-t0:.1f}s)", flush=True)

plist = products.ids
prices = dict(zip(products.ids, products.mapped("list_price")))
pcount = partners.ids
ucount = [u.id for u in salespeople]
start = date(2025, 1, 1)
span = (date(2026, 11, 30) - start).days
dry = os.environ.get("ODOO_DRY") == "1"
created = confirmed = invoiced = 0
t_orders = time.time()
for b in range(0, N, BATCH):
    n = min(BATCH, N - b)
    vals = []
    for _ in range(n):
        lines = []
        for _ in range(rnd.randint(1, 5)):
            pid = rnd.choice(plist)
            lines.append((0, 0, {
                "product_id": pid,
                "product_uom_qty": rnd.randint(1, 10),
                "price_unit": round(prices[pid] * rnd.uniform(0.8, 1.1), 2),
                "discount": rnd.choice([0, 0, 0, 5, 10]),
            }))
        vals.append({
            "partner_id": rnd.choice(pcount),
            "user_id": rnd.choice(ucount),
            "date_order": f"{start + timedelta(days=rnd.randint(0, span))} 10:00:00",
            "order_line": lines,
        })
    orders = Order.create(vals)
    created += n
    to_confirm = orders.filtered(lambda o: rnd.random() < 0.7)
    if to_confirm:
        to_confirm.action_confirm()
        confirmed += len(to_confirm)
        to_invoice = to_confirm.filtered(lambda o: rnd.random() < 0.6)
        if to_invoice:
            moves = to_invoice._create_invoices()
            moves.action_post()
            invoiced += len(moves)
    if dry:
        env.cr.rollback()
    else:
        env.cr.commit()
    print(f"{created}/{N} đơn, xác nhận {confirmed}, hóa đơn ghi sổ {invoiced} ({time.time()-t_orders:.1f}s)", flush=True)
print(f"XONG: {created} đơn, {confirmed} đã xác nhận, {invoiced} hóa đơn, {time.time()-t0:.1f}s{' (DRY, rollback)' if dry else ''}", flush=True)
