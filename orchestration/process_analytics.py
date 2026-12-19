
import os
from sqlalchemy import create_engine, text, URL
from dotenv import load_dotenv

# 1. Load environment variables
load_dotenv()

DATABASE_URL = URL.create(
    drivername="postgresql+psycopg2",
    username=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    host=os.getenv("DB_HOST"),
    port=5432,
    database=os.getenv("DB_NAME")
)

engine = create_engine(DATABASE_URL)


def main():

    # FLOW 1: LOAD DIMENSIONS
    try:
        with engine.begin() as conn:
            conn.execute(text("CALL analytics.load_orders()"))
            conn.execute(text("CALL analytics.load_payments()"))

        print("[SUCCESS] Flow 1: Load dimensions completed.")

    except Exception as e:
        print(f"[ERROR] Flow 1: Load dimensions failed: {e}")


    # FLOW 2: LOAD ORDER FACTS
    try:
        with engine.begin() as conn:
            conn.execute(text("CALL analytics.load_fact_order_items()"))
            conn.execute(text("CALL analytics.load_fact_order_events()"))

        print("[SUCCESS] Flow 2: Load order facts completed.")

    except Exception as e:
        print(f"[ERROR] Flow 2: Load order facts failed: {e}")


    # FLOW 3: LOAD PAYMENT FACT
    try:
        with engine.begin() as conn:
            conn.execute(text("CALL analytics.load_fact_payments()"))

        print("[SUCCESS] Flow 3: Load payment fact completed.")

    except Exception as e:
        print(f"[ERROR] Flow 3: Load payment fact failed: {e}")


    # FLOW 4: CLEANUP
    try:
        with engine.begin() as conn:
            conn.execute(text("CALL staging.cleanup_processed_batches()"))

        print("[SUCCESS] Flow 4: Cleanup completed.")

    except Exception as e:
        print(f"[ERROR] Flow 4: Cleanup failed: {e}")


if __name__ == "__main__":
    main()
