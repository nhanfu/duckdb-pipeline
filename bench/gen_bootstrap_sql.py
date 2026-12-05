import csv, sys
src, out, batch, mode = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
numeric = {2, 3, 5, 6}
ts = {7, 8}
text_cols = {1: False}
head = "CREATE TABLE sale_line (id BIGINT PRIMARY KEY, order_id BIGINT NOT NULL, partner_id BIGINT, name VARCHAR, qty DECIMAL(16,4), price_subtotal DECIMAL(16,2), state VARCHAR, create_date TIMESTAMP, write_date TIMESTAMP, note VARCHAR);\n"
verb = "INSERT OR REPLACE INTO" if mode == "replace" else "INSERT INTO"
def lit(i, v):
    if v == "":
        return "NULL"
    if i in (0, 1, 2) or i in (4, 5):
        return v
    if i in (7, 8):
        return "'" + v + "'"
    return "'" + v.replace("'", "''") + "'"
with open(src, newline="") as f, open(out, "w") as o:
    o.write(head)
    rows = csv.reader(f)
    buf = []
    for r in rows:
        buf.append("(" + ", ".join(lit(i, v) for i, v in enumerate(r)) + ")")
        if len(buf) == batch:
            o.write(verb + " sale_line VALUES " + ", ".join(buf) + ";\n")
            buf = []
    if buf:
        o.write(verb + " sale_line VALUES " + ", ".join(buf) + ";\n")
