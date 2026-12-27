import requests
import click
from google.cloud import storage
from pathlib import Path
import logging

from config import CHUNK_SIZE, BUCKET_NAME, PROJECT_GCS,PAGE_SIZE
from utils import google_storage, to_gcs
URL_API = "https://opendata.enedis.fr/data-fair/api/v1/datasets"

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


def buildurl(dataset):
    url = f"{URL_API}/{dataset}/lines"
    return url



def loadurl(url,debutMois,region,dataset):
    
    finMois = moisCalc(debutMois)
    params = {
        'horodate_gte' : f"{debutMois}-01T00:00:00Z",
        'horodate_lt' : f"{finMois}-01T00:00:00Z",
        'format' : 'csv',
        'size' : PAGE_SIZE,
        'code_region_eq' : region
    }

    dossier_temp = Path('data')/('tmp')

    dossier_temp.mkdir(parents=True,exist_ok=True)

    local_path = (dossier_temp)/(f"{region}_{dataset}_{debutMois}.csv")
    nbpage = 1
    cpt_nb_ligne = 0
    with open (local_path,'wb') as f:
        while url :

            with requests.get(url,params = params,timeout=120,stream=True) as reponse:
                reponse.raise_for_status()
            
                for i,ligne in enumerate (reponse.iter_lines(chunk_size=CHUNK_SIZE)):
                    if ligne :
                        if (nbpage==1) or (i>0):
                                f.write(ligne + b'\n')
                        if i>0 :
                            cpt_nb_ligne+=1

                        
            params = None
            next_data = reponse.links.get('next')
            if next_data:
                url = next_data['url']
            else:
                url = None
            logger.info("écriture de la page numéro %s ",nbpage,)
            
            nbpage +=1
    return local_path,cpt_nb_ligne
        
@click.command()
@click.option('--debutmois',default="2026-01",help="Debut du mois")
@click.option('--dataset',default="conso-inf36-region",help="jeux de donnée (>= 36 Kva ou <= 36 Kva)")
@click.option('--region',default="76",help="Code de region")
@click.option('--bucket_name',default=BUCKET_NAME,help="Nom du bucket")
@click.option('--project',default=PROJECT_GCS,help="Nom du projet gcs")




def main(debutmois,dataset,region,bucket_name,project):


    date = debutmois.split('-')
    year = date[0]
    month = date[1]
    logging.basicConfig(level=logging.INFO,
                                format= "%(asctime)s [%(levelname)s] %(message)s",
                                datefmt="%Y-%m-%d %H:%M:%S",
                                handlers=[
                    logging.StreamHandler(),
                    logging.FileHandler("ingestEnedis_fichier.log", encoding="utf-8"),
                ],)
    bucket = google_storage(bucket_name,project)
    url = buildurl(dataset)

   
    

  
    local_path,cpt_nb_ligne = loadurl(url,debutmois,region,dataset)

    try:
        gcs_path = f"raw/enedis/{dataset}/region={region}/year={year}/month={month}/{local_path.name}"
        if cpt_nb_ligne ==0:
            logger.warning("Fichier lue vide,pour l'instant il n'y a pas de publication pour le mois %s :",debutmois)
        else:
            logger.info("nombre de lignes %s :", cpt_nb_ligne)
            to_gcs(bucket,local_path,gcs_path)
            logger.info("le fichier a été envoyé dans gcs %s : ",gcs_path)
        
    finally:
        local_path.unlink(missing_ok=True)
                          
if __name__ == "__main__" : 
    main()