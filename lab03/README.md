# Lab 03 - three source systems: MySQL, DynamoDB and S3

The notebook `AIE 335 Lab03 Document.ipynb` connects to a relational database (MySQL with Sakila),
a key-value store (DynamoDB, simulated with moto) and object storage (S3, simulated with moto).
`mysql_extract.py` lands two Sakila queries in `raw/sakila/<date>/` with one manifest line each.
Run it with `python mysql_extract.py` from `lab03/` (with `.venv` activated and `.env` in place).

## Part F - done at home

**F1 - the five actors in the most films** (`actor` joined to `film_actor`):

| actor | films |
|---|---|
| GINA DEGENERES | 42 |
| WALTER TORN | 41 |
| MARY KEITEL | 40 |
| MATTHEW CARREY | 39 |
| SANDRA KILMER | 37 |

**F2 - a second extract.** `mysql_extract.py` now has a dictionary `QUERIES` (file name -> SQL), so
each new extract is one entry. `revenue_by_store.json` sums `payment.amount` per store through
`staff`: store 1 has 8,054 payments and 33,482.50, store 2 has 7,990 payments and 33,924.06. MySQL
returns money as `DECIMAL`, which `json` cannot write, so the script uses `default=str`. That keeps
the exact value ("33482.50") and avoids rounding it to a float.

**F3 - if I owned the source.** `products(product_id PK, title, category, price)`,
`carts(cart_id PK, user_id, total, discounted_total)` and
`cart_items(cart_id, line, product_id, quantity, price, discounted_total, PK (cart_id, line))`.
`line` is part of the key for the same reason as in Part C: a cart can hold the same product twice.
I loaded all 194 products and the first page of carts (30 carts, 114 lines) from Lab 02's raw zone
in one transaction. Revenue per category, after discounts, is led by `vehicle` (276,298.41),
`mens-watches` (127,299.79) and `motorcycle` (110,101.35). The sum over all categories,
651,758.23, equals the sum of the 30 carts' `discounted_total`.

The foreign keys `cart_items.cart_id -> carts` and `cart_items.product_id -> products` are part of the
design, but MySQL refused to create them:
`(1142, "REFERENCES command denied to user 'lab03'@'localhost' for table 'sakila.carts'")`.
A5 never granted `REFERENCES`. I did not widen `lab03`'s rights (that needs `sudo mysql`). Instead,
the keys are written as comments in the DDL, and a query checks their rule: 0 lines without a cart
and 0 lines without a product.

## Answers

**1. Why not use `root` in `.env`?** The pipeline needs to read (and in this lab change) one
database, so it gets a user with exactly those rights: the principle of least privilege, which A5
quotes from the lecture. Chapter 5's slides on source systems make this point. I did not have the
slides at hand, so I have not written a slide number here. If `.env` leaks, or the pipeline has a
bug such as a `DELETE` without `WHERE`, the damage stays inside `sakila`. With `root`, the same
mistake can drop any database, create users or read `mysql.user`. Part E4 showed that the limit
works: `lab03` gets error 1142 on `mysql.user`. F3 hit the same limit by accident (no `REFERENCES`).

**2. B5 with `COMMIT` instead of `ROLLBACK`?** The `DELETE` would have become permanent:
`category_copy` would have 0 rows instead of 2, and no later statement could bring them back.
`ROLLBACK` only works while the transaction is open. After `COMMIT` the change is durable (the D of
ACID), and the only way back is a backup.

**3. Which ACID property refused the `INSERT … 999`?** **Consistency.** The database only moves
from one valid state to another, as the schema defines it. With 999, the data type refuses first
(`category_id` is `TINYINT UNSIGNED`, 0-255: *Out of range value*). With 99, the foreign key
refuses (error 1216, the run in the notebook). Both are schema rules that MySQL enforces whatever
the client sends.

**4. Why is `scan` a bad idea on 100 million items?** `scan` reads every item in the table and
applies the filter only afterwards. You pay read capacity, and time, for all 100 million items
even if 13 match, as in C5. It also comes back in 1 MB pages, so it takes thousands of requests.
`get_item` and `query` go straight to one item or one partition through the key. If a question is
asked often, design a key for it (or a secondary index) instead of scanning.

**5. Objects are immutable, and I overwrote one. How?** S3 never edits an object in place.
`put_object` on an existing key stores a **new object** under that key, and the old one stays.
With versioning on, it stays as an earlier version: D4 printed `2 versions`, and the old content
could still be read with its `VersionId`. "Overwrite" changes which version the key points to,
not the bytes of the old object.

**6. Part E: network, credentials or permissions, and how could I tell?**

| Step | Error | Kind | How I could tell |
|---|---|---|---|
| E3 | 2003 *Can't connect … Connection refused* | network | MySQL never answered: the OS refused the port, so the password was never checked |
| E5 | *Could not connect to the endpoint URL* | network | no service at the address (moto stopped) |
| E2 | 1045 *Access denied … using password: YES* | credentials | MySQL answered, so the network is fine, but it rejected who I am |
| E4 | 1142 *SELECT command denied … for table 'user'* | permissions | logged in fine, but refused this one action |

The rule: if the service never answered, it is the network. If it answered "I don't know you", it
is credentials. If it answered "I know you, but no", it is permissions. Check them in that order,
because each one only shows once the one before it works.

## Corrections made to the exercises

- Exercise 4 queried `customer` (584 rows). The task is about `staff` (2 rows, as expected).
- Exercise 6: the third `UPDATE` set `category_id = 1 WHERE name = "Action"`, which matched no row.
  It now renames row 1: `SET name = 'Action' WHERE category_id = 1`.
- Exercise 10 selected `address` twice. It now selects `address.address` once.
- B6: the cell that runs `mysql_extract.py` was missing and is back.
