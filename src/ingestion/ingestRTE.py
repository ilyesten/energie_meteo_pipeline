import requests
import click
from google.cloud import storage
from pathlib import Path
import logging

from config import CHUNK_SIZE, BUCKET_NAME, PROJECT_GCS

URL_API = "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-regional-cons-def/exports/csv"


logger = logging.getLogger(__name__)


def moisCalc(date : str):
    date = date.split('-')
    mois = date[1]

    annee = int(date[0])
    mois = int(mois)
    if mois == 12:
        mois = 1
        annee+=1

    else:
        mois+=1

    moisfin = f"{annee}-{mois:02d}"
    
    return moisfin

    




def loadURL(moisdebut,region):
    
    moisfin = moisCalc(moisdebut)
    params = {
        "where" : f"date_heure >= date'{moisdebut}-01' AND date_heure < date'{moisfin}-01'",
        "refine" : f"code_insee_region:{region}",
        "timezone" : "UTC",
        "use_labels": "false",
        "compressed": "false"
    }

    dossier_temp = Path('data')/('tmp')

    dossier_temp.mkdir(parents=True,exist_ok=True)

    local_path = (dossier_temp)/(f'eco2mix-regional-cons-def_{moisdebut}_{region}.csv')
    with requests.get(URL_API,params= params,timeout=120,stream=True,) as reponse :
        reponse.raise_for_status()
        logger.info("requête envoyée : %s",reponse.url)
        with open(local_path,"wb") as f :
            for chunk in reponse.iter_content(chunk_size=CHUNK_SIZE):
                if chunk:
                    f.write(chunk)
    logger.info("fichier écrit localement : %s ",local_path)
    return local_path


def google_storage(bucket_name,project):
    client = storage.Client(project= project)
    bucket = client.get_bucket(bucket_or_name=bucket_name)
    logger.info("bucket trouvée :  %s",bucket.name)
    return bucket

def to_gcs(bucket : storage.Bucket ,local_path : Path, gcs_path : str):


    blob = bucket.blob(gcs_path)

    blob.upload_from_filename(str(local_path))

    logger.info("fichier écrit dans le bucket dans %s",gcs_path)

@click.command()

@click.option('--moisdebut',default='2025-01',help="Le début du mois qu'on veut")
@click.option('--region',default='76',help='Le code de la region')
@click.option('--bucket_name',default = BUCKET_NAME, help = 'Nom du bucket')
@click.option('--project',default = PROJECT_GCS,help='Nom du projet GCP')



def main(moisdebut,region,bucket_name,project):
    date = moisdebut.split('-')
    year = date[0]
    month = date[1]
    logging.basicConfig(level=logging.INFO,
                            format= "%(asctime)s [%(levelname)s] %(message)s",
                            datefmt="%Y-%m-%d %H:%M:%S",
                            handlers=[
                logging.StreamHandler(),
                logging.FileHandler("ingestRTE_fichier.log", encoding="utf-8"),
            ],)
    local_path = loadURL(moisdebut,region)
    bucket = google_storage(bucket_name,project)
    gcs_path = f"raw/rte_regional/region={region}/year={year}/month={month}/{local_path.name}"
    try:
        to_gcs(bucket,local_path,gcs_path)
    finally:
        local_path.unlink(missing_ok=True)


    




    
if __name__ == "__main__" : 
    main()