"""Lab 03 - extract from a RELATIONAL source (MySQL, Sakila) into the raw zone."""
import csv                                      # writes the manifest file
import json                                     # writes the answer as JSON
import os                                       # reads the settings from the environment
from datetime import date, datetime, timezone   # today's date and the extraction time
from pathlib import Path                        # file paths that work on every system

import pymysql                                  # talks to MySQL
from dotenv import load_dotenv                  # reads .env into the environment

load_dotenv()                                   # settings come from .env, never from the code

RAW = Path(__file__).parent / "raw"             # this lab's raw zone

QUERIES = {                                     # file name -> the query that fills it
    "short_films.json": """
        SELECT film.film_id, film.title, film.length, category.name AS category
        FROM film
        JOIN film_category ON film.film_id = film_category.film_id
        JOIN category ON film_category.category_id = category.category_id
        WHERE film.length < 60
        ORDER BY film.length
    """,
    "revenue_by_store.json": """
        SELECT store.store_id, COUNT(payment.payment_id) AS payments, SUM(payment.amount) AS revenue
        FROM payment
        JOIN staff ON payment.staff_id = staff.staff_id
        JOIN store ON staff.store_id = store.store_id
        GROUP BY store.store_id
        ORDER BY store.store_id
    """,                                        # Part F2: revenue per store
}


def main():
    conn = pymysql.connect(                     # open a connection to the source
        host=os.environ["MYSQL_HOST"],
        port=int(os.environ["MYSQL_PORT"]),
        user=os.environ["MYSQL_USER"],
        password=os.environ["MYSQL_PASSWORD"],
        database=os.environ["MYSQL_DB"],
        cursorclass=pymysql.cursors.DictCursor, # each row comes back as a dictionary
    )
    folder = RAW / "sakila" / date.today().isoformat()
    folder.mkdir(parents=True, exist_ok=True)
    with conn, conn.cursor() as cur:            # both are closed at the end of the block
        for name, query in QUERIES.items():
            cur.execute(query)                  # the database does the work
            rows = cur.fetchall()
            path = folder / name
            # land the answer as it came; default=str keeps DECIMAL money exact ("33489.47")
            path.write_text(json.dumps(rows, indent=2, default=str))
            with open(RAW / "_manifest.csv", "a", newline="") as f:     # one line of lineage
                csv.writer(f).writerow([datetime.now(timezone.utc).isoformat(timespec="seconds"),
                                        "mysql://sakila", path.relative_to(RAW).as_posix(), len(rows)])
            print(f"{len(rows)} rows -> {path.relative_to(RAW.parent)}")


if __name__ == "__main__":
    main()
