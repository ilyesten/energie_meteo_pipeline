import requests
import click
from google.cloud import storage
from pathlib import Path
import logging


logger = logging.getLogger(__name__)




CHUNK_SIZE = 1024 * 1024 

BUCKET_NAME = 'energie-meteo-510513'
PROJECT_GCS = "dtc-de-course-510513"


def google_storage(bucket_name,project):
    client = storage.Client(project= project)
    bucket = client.get_bucket(bucket_or_name=bucket_name)
    logger.info("bucket trouvée")
    return bucket






def to_gcs(bucket : storage.Bucket,local_path : Path ,gcs_path: str):

    blob = bucket.blob(gcs_path)

    blob.upload_from_filename(str(local_path))

    logger.info(f'fichier ajouté dans le cloud dans {gcs_path}')