import math
import time

from fastapi.testclient import TestClient
from fastembed import TextEmbedding

from src.api import app
from src.db import get_connection


def cosine_similarity(vec_a, vec_b):
    dot = 0.0
    norm_a = 0.0
    norm_b = 0.0
    for i in range(len(vec_a)):
        dot = dot + vec_a[i] * vec_b[i]
        norm_a = norm_a + vec_a[i] * vec_a[i]
        norm_b = norm_b + vec_b[i] * vec_b[i]
    return dot / (math.sqrt(norm_a) * math.sqrt(norm_b)) 

def check_database_counts():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM companies;")
            total = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM companies WHERE is_struck_off = TRUE;")
            struck_off = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM companies WHERE embedding IS NOT NULL;")
            with_vec = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM quarantine_events;")
            quarantined = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM processed_messages;")
            processed = cur.fetchone()[0]

    print("=== DATABASE SUMMARY ===")
    print("Total companies:", total)
    print("With embeddings:", with_vec)
    print("Struck off:", struck_off)
    print("Quarantined events:", quarantined)
    print("Processed messages:", processed)

def check_api_latency():
    client = TestClient(app)

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT registration_number
                FROM companies
                WHERE is_struck_off = FALSE
                ORDER BY registration_number
                LIMIT 50;
                """
            )
            rows = cur.fetchall()

    timings_ms = []
    for row in rows:
        reg = row[0]
        start = time.perf_counter()
        response = client.get(f"/companies/{reg}/similar?limit=4")
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        assert response.status_code == 200
        timings_ms.append(elapsed_ms)

    timings_ms.sort()
    avg_ms = sum(timings_ms) / len(timings_ms)
    p50_ms = timings_ms[int(len(timings_ms) * 0.50)]
    p95_ms = timings_ms[int(len(timings_ms) * 0.95)]

    print("")
    print("=== API LATENCY (50 real queries) ===")
    print("Average (ms):", round(avg_ms, 2))
    print("Median p50 (ms):", round(p50_ms, 2))
    print("p95 (ms):", round(p95_ms, 2))

def compare_bilingual_models():
    pairs = [
        ("Cafe (EN vs BM)", "Operating cafes and coffee shops in the Klang Valley", "Mengusahakan kedai kopi dan kafe di the Klang Valley"),
        ("Hotel (EN vs BM)", "Boutique hotel in Penang", "Hotel butik di Seremban"),
        ("Consulting (EN vs BM)", "Management consulting for SMEs", "Perunding pengurusan untuk PKS"),
        ("Pharmacy (EN vs BM)", "Community pharmacy and health supplements", "Farmasi komuniti dan makanan tambahan"),
        ("Kindergarten (EN vs BM)", "Private kindergarten and childcare centre", "Tadika swasta dan taska di Penang"),
        ("Unrelated control", "Boutique hotel in Penang", "Production of rubber gloves for export"),
    ]

    en_model = TextEmbedding(model_name="BAAI/bge-small-en-v1.5")
    multi_model = TextEmbedding(model_name="sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2")

    print("")
    print("=== ENGLISH-ONLY vs MULTILINGUAL (Cosine Similarity) ===")
    for label, text_a, text_b in pairs:
        en_vecs = list(en_model.embed([text_a, text_b]))
        multi_vecs = list(multi_model.embed([text_a, text_b]))

        en_score = cosine_similarity(en_vecs[0].tolist(), en_vecs[1].tolist())
        multi_score = cosine_similarity(multi_vecs[0].tolist(), multi_vecs[1].tolist())

        print(f"{label:24s} | EN-only: {en_score:.3f} | Multilingual: {multi_score:.3f}")


if __name__ == "__main__":
    check_database_counts()
    check_api_latency()
    compare_bilingual_models()