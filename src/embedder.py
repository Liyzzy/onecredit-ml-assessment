from fastembed import TextEmbedding

MODEL_NAME = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"

def load_model():
    print("Loading embedding model:", MODEL_NAME)
    model = TextEmbedding(model_name=MODEL_NAME)
    return model

# This one is to build clean text from a company field
def build_company_text(company):
    nature = company.get("nature_of_business")
    industry = company.get("industry")
    name = company.get("company_name")

    if nature:
        if industry:
            return nature + ". Industry: " + industry
        else:
            return nature

    if industry and name:
        return industry + " - " + name
    if industry:
        return industry
    if name:
        return name

    return None


# Then turn a batch of text into 384 number vectors using multilingual CPU model
def embed_texts(model, texts):
    if len(texts) == 0:
        return []

    raw_vectors = model.embed(texts)
    result = []
    for vec in raw_vectors:
        result.append(vec.tolist())
    return result


if __name__ == "__main__":
    model = load_model()
    samples = [
        "Boutique hotel in Penang",
        "Hotel butik di Seremban",
        "Production of rubber gloves for export",
    ]
    vectors = embed_texts(model, samples)

    print("Vectors created:", len(vectors))
    print("Vector size (dimensions):", len(vectors[0]))

