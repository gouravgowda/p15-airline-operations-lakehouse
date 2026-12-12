"""Show RDS fact tables (read-only display for demo/viva).

Connects to the airline-db MySQL instance, lists tables in database
airline_dw, prints row counts and all rows from the two fact tables.
Nothing is modified. Password is prompted hidden (getpass) - never
hard-code it, never screenshot while typing.

Run from the project folder:
  py -3.10 show_rds_facts.py
"""
import getpass
import sys

try:
    import pymysql
except ImportError:
    sys.exit("pymysql not installed. Run: py -3.10 -m pip install pymysql")


def main():
    host = input("RDS endpoint host (paste from RDS console Endpoints): ").strip()
    user = input("Master username [admin]: ").strip() or "admin"
    port_str = input("Port [3306]: ").strip() or "3306"
    password = getpass.getpass("Master password (hidden, just type it): ")

    conn = pymysql.connect(
        host=host, port=int(port_str), user=user, password=password,
        connect_timeout=30, autocommit=True, read_only=True,
    )
    print(f"Connected to {host}:{port_str} as {user}")
    with conn.cursor() as cur:
        cur.execute("USE airline_dw")
        cur.execute("SHOW TABLES")
        print("\nTables in airline_dw:", [r[0] for r in cur.fetchall()])

        cur.execute("SELECT COUNT(*) FROM fact_flight_performance")
        print("\nfact_flight_performance rows =", cur.fetchone()[0])
        cur.execute(
            "SELECT flight_id, carrier, origin, dest, dep_delay_min, "
            "arr_delay_min, block_time_min, status, quality_flag "
            "FROM fact_flight_performance ORDER BY sched_dep_utc"
        )
        cols = [d[0] for d in cur.description]
        print(" | ".join(cols))
        for row in cur.fetchall():
            print(" | ".join("-" if v is None else str(v) for v in row))

        cur.execute("SELECT COUNT(*) FROM fact_delay_propagation")
        print("\nfact_delay_propagation rows =", cur.fetchone()[0])
        cur.execute("SELECT * FROM fact_delay_propagation")
        cols = [d[0] for d in cur.description]
        print(" | ".join(cols))
        for row in cur.fetchall():
            print(" | ".join("-" if v is None else str(v) for v in row))
    conn.close()
    print("\nDONE - RDS fact tables displayed.")


if __name__ == "__main__":
    main()
