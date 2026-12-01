from google.cloud import storage
from pathlib import Path
import logging
logger = logging.getLogger(__name__)

def google_storage(bucket_name,project):
    client = storage.Client(project= project)
    bucket = client.get_bucket(bucket_or_name=bucket_name)
    logger.info("bucket trouvée :  %s",bucket.name)
    return bucket






def to_gcs(bucket : storage.Bucket,local_path : Path ,gcs_path: str):

    blob = bucket.blob(gcs_path)

    blob.upload_from_filename(str(local_path))

    logger.info("fichier écrit dans le bucket dans %s",gcs_path)