# Image Spark du projet : Spark 3.5.3 officiel + Great Expectations
# Construite une fois, utilisee par tous les scripts (Bronze, Silver, qualite, streaming).
# Attention : l'image officielle tourne sous Python 3.8, d'ou les versions fixees ci-dessous.
FROM apache/spark:3.5.3-python3
USER root

# pip n'est pas fourni dans l'image de base
RUN apt-get update && apt-get install -y --no-install-recommends python3-pip \
    && rm -rf /var/lib/apt/lists/*

# pip recent (le pip d'origine choisit des paquets incompatibles avec Python 3.8)
RUN pip3 install --no-cache-dir --upgrade "pip<25"

# Great Expectations, avec notebook et numpy fixes pour rester compatibles Python 3.8
RUN pip3 install --no-cache-dir --default-timeout=300 --retries 10 \
    great-expectations==0.18.21 "notebook<7" "numpy<2"

WORKDIR /app