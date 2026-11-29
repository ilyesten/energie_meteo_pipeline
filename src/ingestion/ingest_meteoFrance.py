import requests
import click
from google.cloud import storage
from pathlib import Path
import logging

logger = logging.getLogger(__name__)






def buildurl(dep,period,base_url):
    url =(f'{base_url}{dep}_{period}.csv.gz')
    logger.info('Url assemblé')
    return url


def loadurl(dep,period,url):
   
   dossier_temp =  Path('data')/('tmp')

   dossier_temp.mkdir(parents=True,exist_ok=True)
   logger.info('Dossier crée')
   local_path = (dossier_temp)/(f'H_{dep}_{period}.csv.gz')
   
   with requests.get(url,timeout=30,stream=True) as reponse : 
       reponse.raise_for_status()

       with open (local_path,'wb') as f:
            for chunk in reponse.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)
   logger.info(f'fichier écrit localement dans {local_path}') 
   return local_path






def google_storage(bucket_name,project):

    storage_client = storage.Client(project=project)


    bucket = storage_client.get_bucket(bucket_name)
    logger.info('Bucket trouvé ')


    return bucket




def to_gcs(bucket : storage.Bucket,local_path : Path ,gcs_path: str):

    blob = bucket.blob(gcs_path)

    blob.upload_from_filename(str(local_path))

    logger.info(f'fichier ajouté dans le cloud dans {gcs_path}')




base_url = f'https://meteofrance.s3.sbg.io.cloud.ovh.net/data/synchro_ftp/BASE/HOR/H_'
@click.command()

@click.option('--dep',default = '31',help = 'Code du département sur deux caractères (ex. 31, 2A)' )
@click.option('--period',default = 'latest-2025-2026',help="Période du fichier Météo-France (ex. 1910-1919, previous-2020-2024, latest-2025-2026)")
@click.option('--bucket_name',default = 'energie-meteo-510513',help = "Nom du bucket GCS de destination" )
@click.option('--project',default = 'dtc-de-course-510513',help="Identifiant du projet GCP")
def main(dep,period,bucket_name,project):
    logging.basicConfig(level=logging.INFO,
                        format= "%(asctime)s [%(levelname)s] %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S",
                        handlers=[
            logging.StreamHandler(),
            logging.FileHandler("ingest_meteoFrance_fichier.log", encoding="utf-8"),
        ],)
    
    bucket = google_storage(bucket_name,project)  
    url = buildurl(dep,period,base_url)
    
    local_path = loadurl(dep,period,url)
    gcs_path = f'raw/meteo/department={dep}/{local_path.name}'
    try:     
        to_gcs(bucket,local_path,gcs_path)
    finally:
        
        local_path.unlink(missing_ok=True)
        logger.info('Fichier temporaire supprimé')
    











if __name__ == '__main__':
    
    
    
    
    main()

    # bucket_name = 'energie-meteo-510513'
    # dep = '31'
    # period = 'latest-2025-2026'
    # base_url = f'https://meteofrance.s3.sbg.io.cloud.ovh.net/data/synchro_ftp/BASE/HOR/H_'
    # gcs_path = f'raw/meteo/department={dep}/H_{dep}_{period}.csv.gz'
    
    
  










     