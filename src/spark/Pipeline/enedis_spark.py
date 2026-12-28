from pyspark.sql import SparkSession, functions as f , Window
import logging
from config import BUCKET_NAME
from utils import configurer_spark,moisCalc,extr_year_month,lister_mois
import click
from datetime import datetime

logger = logging.getLogger(__name__)


CONFIG_SEGMENTS = {
    "conso-inf36-region": {
        "plages": ["P0: Total <= 36 kVA"],
        "colonnes_cle": ["date_heure", "code_region", "Profil", "Plage_de_puissance_souscrite"],
        "colonnes_plus": [],
        "libelle": 'inf36'
    },
    "conso-sup36-region": {
        "plages": ["P3: Total ]36-250] kVA", "P7: Total > 250 kVA"],
        "colonnes_cle": ["date_heure", "code_region", "Profil", "secteur_act", "Plage_de_puissance_souscrite"],
        "colonnes_plus": [("Secteur activité","secteur_act")],
        "libelle": 'sup36'
    },
}




def lecture(spark,debut_mois,bucket_name,segment,region):
    year,month = extr_year_month(debut_mois)
    df_raw = spark.read.csv(f"gs://{bucket_name}/raw/enedis/{segment}/region={region}/year={year}/month={month}",sep=',',header=True)
    return df_raw





def cast(df_raw,config):

    colonne_plus = [f.col(raw).cast('string').alias(clean) for (raw,clean) in config['colonnes_plus']]
   
    df_cast = df_raw.select(df_raw["Horodate"].cast('timestamp').alias("date_heure"),
                    df_raw["Région"].alias('region'),
                    df_raw["Code région"].alias("code_region").cast('string'),
                    df_raw["Profil"].cast('string'),
                    df_raw["Plage de puissance souscrite"].alias('Plage_de_puissance_souscrite').cast('string'),
                    df_raw['Nb points soutirage'].alias('Nb_points_soutirage').cast('integer'),
                    df_raw['Total énergie soutirée (Wh)'].alias('Total_energie_soutiree_Wh').cast('long'),
                    *colonne_plus
                    )
    return df_cast

def controler_region(df_cast,region):
    df_cast = df_cast.withColumn('code_region',f.col('code_region').cast('string'))
    nb_erreur_region = df_cast.filter((f.col('code_region')!=region)| (f.col('code_region').isNull()) ).count()
    if nb_erreur_region >0:
        raise ValueError(f"erreur d'identifiacation du code region, avec {nb_erreur_region} codes regions mauvais")
    logger.info("le code région est valide")


def controler_uniciter(df_cast,config):
    doublon = df_cast.groupBy(*config['colonnes_cle']).count().filter(f.col('count')>1)
    nb_doubl = doublon.count()
    if nb_doubl >0:
        raise ValueError(f"Il y un probleme d'unicité avec {nb_doubl} doublons ")
    logger.info("il n'y a pas de doublon, contrôle d'unicité effectué")


def filtrer_plage(df_cast,config):
    plages = config['plages']
    df_filtrer_plage = df_cast.filter(f.col('Plage_de_puissance_souscrite').isin(plages))
    return df_filtrer_plage



def aggreger(df_filtrer_plage):
    df_aggrega = df_filtrer_plage.groupBy("date_heure","region","code_region").agg(f.sum("Total_energie_soutiree_Wh").alias("total_energie_wh"),
                                                   f.count(f.when(f.col('Total_energie_soutiree_Wh').isNull(),1)).alias("nb_valeurs_nul"))
    return df_aggrega

def converir( df_aggrega):

    df_converti = df_aggrega.withColumn("total_enrgie_MW",f.col("total_energie_wh")/0.5/1000000).orderBy('date_heure')

    return df_converti

def ajouter_segment(df_converti,config):
    segment = config['libelle']
    df_segment = df_converti.withColumn("segment",f.lit(segment))
    return df_segment

def partitionner_decaler(df_segement):
    # On calcule le mois et l'annee avant le decalage sinon la derniere demi-heure serait decaler dans la partition suivante
    df_partion = df_segement.withColumn('year',f.year("date_heure")).withColumn('month',f.month('date_heure'))

    # le decalage de 30min en plus
    df_decalage = df_partion.withColumn('date_heure',f.col('date_heure') + f.expr("INTERVAL 30 MINUTES"))
    return df_decalage 

def controle_final(df_decalage,debut_mois):
    nb_ligne = df_decalage.count()
    moisFin = moisCalc(debut_mois)
    mois_actu = datetime.strptime(debut_mois,"%Y-%m")
    mois_suivant = datetime.strptime(moisFin,"%Y-%m")
    nb_jour = mois_suivant - mois_actu
    nb_jour = nb_jour.days
    nb_ligne_attendu = nb_jour * 24 * 60//30 
    nb_conso_null = df_decalage.filter(f.col('total_enrgie_MW').isNull()).count()
    df_val_masque = df_decalage.groupBy('nb_valeurs_nul').count()
    lignes = df_val_masque.collect()


    if nb_ligne != nb_ligne_attendu : 
        raise ValueError(f"probleme de coherence du nombre de ligne\n nombre de lignes attendues : {nb_ligne_attendu}\n nombre de lignes effectives : {nb_ligne}")
    logger.info(f"le nombre de ligne est coherent, avec {nb_ligne} lignes")

    if nb_conso_null >0 :
        raise ValueError(f" présence de {nb_conso_null} consommations nulles")
    logger.info("il n'y a aucune consommation en MW nulles")
    for row in lignes:

        logger.info("%s valeurs masquées : %s demi-heures", row.nb_valeurs_nul, row["count"])



def ecrire(df_decalage,bucket_name):
    gcs_path = f"gs://{bucket_name}/processed/enedis"
    df_decalage.write.mode("overwrite").partitionBy('segment',"code_region","year","month").parquet(gcs_path)

def traiter_mois(spark,debutmois,bucket_name,segment,region):
    config = CONFIG_SEGMENTS[segment]
    logger.info("en cours, le traitement du mois suivant %s, pour la region %s, pour le segment %s",debutmois,region,segment)
    df_raw = lecture(spark,debutmois,bucket_name,segment,region)
            
    logger.info("Lecture terminée")
    df_cast = cast(df_raw,config)
    df_cast.cache()
    controler_region(df_cast,region)
    controler_uniciter(df_cast,config)

    df_filtrer_plage = filtrer_plage(df_cast,config)

    df_aggrega = aggreger(df_filtrer_plage)

    df_converti = converir(df_aggrega)
    df_segment = ajouter_segment(df_converti,config)

    df_decalage = partitionner_decaler(df_segment)
    controle_final(df_decalage,debutmois)

    ecrire(df_decalage,bucket_name)
    df_cast.unpersist()


@click.command()
@click.option("--debutmois",default = "2025-10",help="debut du mois traité")
@click.option("--bucket-name",default = BUCKET_NAME,help="nom du bucket")
@click.option("--segment",default = "conso-inf36-region" ,help="le segment (>36 ou <36) du dataset")
@click.option("--region",default = "76" ,help="le code de la région")
@click.option("--finmois",default=None, help="le mois où se termine la periode d'analyse")
@click.option("--env",type=click.Choice(['local','cloud']),default='local',help="l'environnmemnt en local ou en cloud")


def main(debutmois,bucket_name,segment,region,env,finmois):
    handlers =  None
    if finmois is None:
        finmois = debutmois
    if env =='local':
            handlers = [logging.StreamHandler(),logging.FileHandler("Enedis_Spark.log", encoding="utf-8"),]

    logging.basicConfig(level=logging.INFO,
                                        format= "%(asctime)s [%(levelname)s] %(message)s",
                                        datefmt="%Y-%m-%d %H:%M:%S",
                                        handlers=handlers)
    liste_mois = lister_mois(debutmois,finmois)
    mois_en_echec = []
    spark = configurer_spark(env)
    logger.info('Spark est configuré')
   
    try:
        for mois in liste_mois:
            try:
                traiter_mois(spark,mois,bucket_name,segment,region)
            except Exception:
                logger.exception(f"le mois {mois} a provoqué une erreur, c'est un mois d'échec")
                mois_en_echec.append(mois)


        if len(mois_en_echec) > 0:
            raise ValueError(f"les mois en échecs sont : {mois_en_echec}")        
        logger.info("Ecriture des parquet terminée ")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
    
