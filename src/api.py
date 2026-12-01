from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import RedirectResponse

from src.db import get_connection

app = FastAPI(title="OneCredit Similar Companies API")


@app.get("/")
def home():
    return RedirectResponse(url="/docs")


@app.get("/health")
def health_check():
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1;")
        return {"status": "ok"}
    except Exception:
        raise HTTPException(status_code=503, detail="Database unavailable")


@app.get("/companies/{registration_number}/similar")
def get_similar_companies(
    registration_number: str,
    limit: int = Query(default=4, ge=1, le=20),
):
    clean_reg = registration_number.strip().upper()

    with get_connection() as conn:
        with conn.cursor() as cur:
            # find the company that the user clicked on
            cur.execute(
                """
                SELECT
                    registration_number,
                    company_name,
                    nature_of_business,
                    industry,
                    state,
                    is_struck_off,
                    embedding
                FROM companies
                WHERE registration_number = %s;
                """,
                (clean_reg,),
            )
            target = cur.fetchone()

            if target is None:
                raise HTTPException(status_code=404, detail="Company not found")

            target_reg = target[0]
            target_name = target[1]
            target_nature = target[2]
            target_industry = target[3]
            target_state = target[4]
            target_struck_off = target[5]
            target_embedding = target[6]

            # if no embedding exists, return an empty list safely
            if target_embedding is None:
                return {
                    "company": {
                        "registrationNumber": target_reg,
                        "companyName": target_name,
                        "natureOfBusiness": target_nature,
                        "industry": target_industry,
                        "state": target_state,
                        "isStruckOff": target_struck_off,
                    },
                    "similar": [],
                }

            # run pgvector cosine search (exclude the self and struck-off companies)
            cur.execute(
                """
                SELECT
                    registration_number,
                    company_name,
                    nature_of_business,
                    industry,
                    state,
                    1 - (embedding <=> %s) AS similarity
                FROM companies
                WHERE registration_number != %s
                  AND is_struck_off = FALSE
                  AND embedding IS NOT NULL
                ORDER BY embedding <=> %s
                LIMIT %s;
                """,
                (target_embedding, clean_reg, target_embedding, limit),
            )
            rows = cur.fetchall()

    # format rows cleanly for the portal cards
    similar_list = []
    for row in rows:
        item = {
            "registrationNumber": row[0],
            "companyName": row[1],
            "natureOfBusiness": row[2],
            "industry": row[3],
            "state": row[4],
            "similarity": round(float(row[5]), 4),
        }
        similar_list.append(item)

    return {
        "company": {
            "registrationNumber": target_reg,
            "companyName": target_name,
            "natureOfBusiness": target_nature,
            "industry": target_industry,
            "state": target_state,
            "isStruckOff": target_struck_off,
        },
        "similar": similar_list,
    }