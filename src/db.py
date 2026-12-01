import os
import psycopg
from pgvector.psycopg import register_vector


def get_database_url():
    port = os.environ.get("POSTGRES_PORT", "5432")
    default_url = f"postgresql://postgres:postgres@127.0.0.1:{port}/companies"
    return os.environ.get("DATABASE_URL", default_url)


def init_db():
    db_url = get_database_url()

    with psycopg.connect(db_url) as conn:
        with conn.cursor() as cur:
            # Turn on pgvector inside Postgres
            cur.execute("CREATE EXTENSION IF NOT EXISTS vector;")

            # Main companies table (1 row per company)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS companies (
                    registration_number TEXT PRIMARY KEY,
                    company_name TEXT,
                    nature_of_business TEXT,
                    industry TEXT,
                    state TEXT,
                    is_struck_off BOOLEAN NOT NULL DEFAULT FALSE,
                    updated_at TIMESTAMPTZ NOT NULL,
                    embedding vector(384)
                );
            """)

            # Fast HNSW index for cosine similarity search
            cur.execute("""
                CREATE INDEX IF NOT EXISTS companies_embedding_hnsw_idx
                ON companies
                USING hnsw (embedding vector_cosine_ops);
            """)

            # Fast duplicate-message tracker
            cur.execute("""
                CREATE TABLE IF NOT EXISTS processed_messages (
                    message_id TEXT PRIMARY KEY,
                    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
            """)

            # Quarantine table for broken/malformed messages
            cur.execute("""
                CREATE TABLE IF NOT EXISTS quarantine_events (
                    id BIGSERIAL PRIMARY KEY,
                    message_id TEXT,
                    reason TEXT NOT NULL,
                    raw_body TEXT NOT NULL,
                    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
            """)

        conn.commit()


def get_connection():
    db_url = get_database_url()
    conn = psycopg.connect(db_url)
    register_vector(conn)
    return conn

def is_message_processed(cur, message_id):
    cur.execute(
        "SELECT 1 FROM processed_messages WHERE message_id = %s;",
        (message_id,),
    )
    row = cur.fetchone()
    if row is not None:
        return True
    else:
        return False


def mark_message_processed(cur, message_id):
    cur.execute(
        """
        INSERT INTO processed_messages (message_id)
        VALUES (%s)
        ON CONFLICT (message_id) DO NOTHING;
        """,
        (message_id,),
    )


def save_quarantine(cur, message_id, reason, raw_body):
    cur.execute(
        """
        INSERT INTO quarantine_events (message_id, reason, raw_body)
        VALUES (%s, %s, %s);
        """,
        (message_id, reason, raw_body),
    )


def upsert_company(cur, company, embedding):
    cur.execute(
        """
        INSERT INTO companies (
            registration_number,
            company_name,
            nature_of_business,
            industry,
            state,
            is_struck_off,
            updated_at,
            embedding
        )
        VALUES (%s, %s, %s, %s, %s, FALSE, %s, %s)
        ON CONFLICT (registration_number) DO UPDATE
        SET
            company_name = EXCLUDED.company_name,
            nature_of_business = EXCLUDED.nature_of_business,
            industry = EXCLUDED.industry,
            state = EXCLUDED.state,
            is_struck_off = FALSE,
            updated_at = EXCLUDED.updated_at,
            embedding = EXCLUDED.embedding
        WHERE EXCLUDED.updated_at > companies.updated_at;
        """,
        (
            company["registration_number"],
            company["company_name"],
            company["nature_of_business"],
            company["industry"],
            company["state"],
            company["updated_at"],
            embedding,
        ),
    )


def mark_company_struck_off(cur, reg_number, updated_at):
    cur.execute(
        """
        INSERT INTO companies (
            registration_number,
            is_struck_off,
            updated_at
        )
        VALUES (%s, TRUE, %s)
        ON CONFLICT (registration_number) DO UPDATE
        SET
            is_struck_off = TRUE,
            updated_at = EXCLUDED.updated_at
        WHERE EXCLUDED.updated_at > companies.updated_at;
        """,
        (reg_number, updated_at),
    )


if __name__ == "__main__":
    init_db()
    print("Database tables and pgvector index are ready!")