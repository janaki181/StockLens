from dotenv import load_dotenv

# Load Neon credentials before importing db_bootstrap
load_dotenv(".env.neon", override=True)

from sqlalchemy import text
from db_bootstrap import get_engine

engine = get_engine()

try:
    with engine.connect() as connection:
        result = connection.execute(
            text("SELECT current_database(), current_user, version()")
        )
        database, user, version = result.fetchone()

        print("✅ Neon connection successful!")
        print("Database:", database)
        print("User:", user)
        print("PostgreSQL:", version.split(",")[0])

finally:
    engine.dispose()