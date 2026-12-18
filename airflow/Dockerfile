# Image Airflow avec les dépendances des scripts du pipeline (connecteur, producer, validateur).
# Construite par docker-compose (contexte : racine du projet, pour lire requirements.txt).
FROM apache/airflow:2.10.5

COPY requirements.txt /tmp/requirements.txt

# Airflow est réépinglé pour que pip ne le mette pas à jour (ou ne le rétrograde pas)
# en installant les dépendances du projet.
# pyarrow 21 : l'image fournit pyarrow 19, qui ne sait pas lire le Parquet publié sur Hugging Face
# (« OSError: Repetition level histogram size mismatch »). Pas au-delà : les versions récentes
# exigent NumPy 2, alors que l'image Airflow est livrée avec NumPy 1.26.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "pyarrow==21.0.0" -r /tmp/requirements.txt \
    && pip check \
    && python -c "import pyarrow.parquet, pandas, confluent_kafka, jsonschema, huggingface_hub, dotenv"
