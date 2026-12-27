import requests
import click


from pathlib import Path
import logging


logger = logging.getLogger(__name__)




CHUNK_SIZE = 1024 * 1024 
PAGE_SIZE = 10000

BUCKET_NAME = 'energie-meteo-510513'
PROJECT_GCS = "dtc-de-course-510513"


