from pyspark.sql import SparkSession, functions as f 
import logging
from config import BUCKET_NAME
from utils import configurer_spark,moisCalc,calculer_nb_jour,lister_mois
import click
logger = logging.getLogger('_main_')
NB_HEURES_JOUR = 24
COG_PATH = "gs://energie-meteo-510513/raw/cog/2026/v_departement_2026.csv"
SEUIL_RATIO_KO = 0.05

def lecture(dataset,spark,bucket_name):
    df = spark.read.parquet(f"gs://{bucket_name}/processed/{dataset}")
    return df

def lister_departements(spark,region):
    df_departements = spark.read.csv(COG_PATH,sep=',',header=True)
    df_departements = df_departements.filter(f.col("REG")== region)
    df_departements = df_departements.select(df_departements["DEP"].alias('department'))
    return df_departements


def garder_departements_region(df_departements,df_meteo):
    df_meteo = df_meteo.withColumn('department',f.col('department').cast('string'))
    df_meteo = df_meteo.withColumn('department',f.lpad('department',2,'0'))
    df_join_dep_meteo = df_meteo.join(df_departements,on='department',how='inner')
    return df_join_dep_meteo



def filtrer_mois(df,debutmois,col_mois):
    moisfin = moisCalc(debutmois)
    df_filtrer_mois = df.filter((f.col(col_mois)>=debutmois) & (f.col(col_mois) < moisfin) )
    return df_filtrer_mois 


def controler_demi_heures_enedis(df_filtrer_mois_enedis,debutmois,region):
    df_filtrer_mois_enedis = df_filtrer_mois_enedis.filter(f.col('code_region').cast('string') == region)
    moisFin =moisCalc(debutmois)
    nb_jour = calculer_nb_jour(debutmois,moisFin)
    nb_ligne_attendu = nb_jour * 48 *2
    nb_ligne = df_filtrer_mois_enedis.count()
    if nb_ligne != nb_ligne_attendu:
        raise ValueError(f"Pour enedis, probleme de nombre de ligne \n lignes attendu :  {nb_ligne_attendu} \n lignes actuelles : {nb_ligne} ")
    logger.info("nombre de lignes de la table enedis %s : ",nb_ligne)
    

def trunc_date_enedis_rte(df_filtrer_mois):
    df_trunc_date = df_filtrer_mois.withColumn("heure_utc",f.date_trunc("hour",f.col("date_heure")))
    return df_trunc_date

def moyenne_rte(df_trunc_date_rte,region):
    df_trunc_date_rte = df_trunc_date_rte.filter(f.col('code_insee_region').cast('string')==region)
    df_rte_conso_mean = df_trunc_date_rte.groupBy('heure_utc','code_insee_region').agg(f.mean('consommation').alias('moyenne_conso_par_heure'),f.count('date_heure').alias('nb_demi_heure'),f.max('conso_imputee').alias('conso_imputee'))
    df_rte_conso_mean = df_rte_conso_mean.withColumnRenamed('code_insee_region','code_region')
    df_rte_conso_mean =df_rte_conso_mean.withColumn('code_region',f.col('code_region').cast('string'))
    return df_rte_conso_mean

def moyenne_enedis(df_trunc_date_enedis,region): 
    df_trunc_date_enedis = df_trunc_date_enedis.filter(f.col('code_region').cast('string')==region)
    df_enedis_moyenne = df_trunc_date_enedis.groupBy("code_region","heure_utc").pivot('segment',['inf36','sup36']).agg(f.mean('total_enrgie_MW'))
    df_enedis_moyenne =df_enedis_moyenne.withColumn('code_region',f.col('code_region').cast('string'))
    df_enedis_moyenne = df_enedis_moyenne.withColumnRenamed("inf36","conso_enedis_inf36_mw").withColumnRenamed("sup36","conso_enedis_sup36_mw")
    return df_enedis_moyenne


def lister_stations_24h (df_meteo):
    df_group_meteo = df_meteo.groupBy("NUM_POSTE",).agg(f.count_distinct(f.hour('horodatage_utc')).alias('heure_distinct'))
    df_group_meteo = df_group_meteo.filter(f.col('heure_distinct')==NB_HEURES_JOUR)
    df_station_meteo = df_group_meteo.select(df_group_meteo['NUM_POSTE'])
    return df_station_meteo

def controle_nb_station(df_group_meteo):
    nb_station = df_group_meteo.count()
    if nb_station ==0:
        raise ValueError(f"Erreur de nombre de station méteo france avec {nb_station}")
    logger.info("controle de nombre de station validé, avec un nb de station de %s : ",nb_station)

# dans le main filtrer sur le mois df_meteo qui sera donc df_meteo_mois
def moyenne_par_departement_meteo(df_station_meteo,df_meteo_mois):
    df_join_meteo = df_station_meteo.join(df_meteo_mois,on='NUM_POSTE',how='inner')
    df_meteo_moyenne_departement = df_join_meteo.groupBy('department','horodatage_utc').agg(f.mean('T').alias('moyenne_temp'),f.count('NUM_POSTE').alias('nb_station'))
    return df_meteo_moyenne_departement

def moyenne_par_region_meteo(df_meteo_moyenne_departement):
    df_meteo_moyenne_region =df_meteo_moyenne_departement.groupBy("horodatage_utc").agg(f.mean('moyenne_temp').alias('temperature_moy'),f.count('department').alias("nb_departement"))
    df_meteo_moyenne_region = df_meteo_moyenne_region.withColumnRenamed('horodatage_utc','heure_utc')
    return df_meteo_moyenne_region



def controler_nb_departements(df_meteo_moyenne_region,df_departements):
    nb_dep_attendu = df_departements.count()
    nb_erreur_dep = df_meteo_moyenne_region.filter(f.col("nb_departement") !=nb_dep_attendu).count()
    if nb_erreur_dep >0 :
        raise ValueError(f"nombre d'heures avec des départements manquants\n nombre d'heures en erreur : {nb_erreur_dep}\n nombre de départements attendu : {nb_dep_attendu}")
    logger.info("controle de nombre de departement validé avex le nb de DEPARTEMENT QUI EST DE %s :  ",nb_dep_attendu)



def joindre_sources(df_meteo_moyenne_region,df_enedis_moyenne,df_rte_conso_mean):
    df_joined_rte_enedis= df_rte_conso_mean.join(df_enedis_moyenne, on = ["heure_utc","code_region"],how="inner")
    df_joined_meteo_rte_enedis = df_joined_rte_enedis.join(df_meteo_moyenne_region,on='heure_utc',how='inner')
    return df_joined_meteo_rte_enedis


def controle_finale(df_joined_meteo_rte_enedis,debutmois):
    moisFin = moisCalc(debutmois)
    nb_jour = calculer_nb_jour(debutmois,moisFin)
    ligne_attendu = nb_jour * 24
    nb_ligne = df_joined_meteo_rte_enedis.count()
    if ligne_attendu!= nb_ligne:
        raise ValueError(f"pour la table finale, probleme de nombre de ligne \n lignes attendu :  {ligne_attendu} \n lignes actuelles : {nb_ligne}")
    logger.info("nombre de lignes de la table finale %s : ",nb_ligne)

    df_agrega = df_joined_meteo_rte_enedis.agg(f.count(f.when(f.col('temperature_moy').isNull(),1)).alias('nb_temperature_null'),
                                               f.count(f.when(f.col('conso_enedis_inf36_mw').isNull(),1)).alias('nb_inf36_null'),
                                               f.count(f.when(f.col('conso_enedis_sup36_mw').isNull(),1)).alias('nb_sup36_null'),
                                               f.count(f.when(f.col('nb_demi_heure')!=2,1)).alias('nb_demi_heure_ko'),
                                               f.count(f.when(f.col('moyenne_conso_par_heure').isNull(),1)).alias('nb_rte_null'),
                                               f.count(f.when(f.col('conso_enedis_inf36_mw') + f.col('conso_enedis_sup36_mw')> f.col('moyenne_conso_par_heure'),1)).alias('nb_ratio_ko')
                                               
                                               
                                               
                                               )
    erreurs = df_agrega.first().asDict()
    nb_ratio_ko = erreurs.pop("nb_ratio_ko")

    if any(c > 0 for c in erreurs.values()):
        raise ValueError(f"contrôles qualité en échec : {erreurs}")
    logger.info("aucune valeur nulle ni demi-heure manquante")

    part_ratio_ko = nb_ratio_ko / nb_ligne
    if part_ratio_ko > SEUIL_RATIO_KO:
        raise ValueError(f"Enedis dépasse RTE sur {nb_ratio_ko} heures ({part_ratio_ko:.1%} du mois)")
    if nb_ratio_ko > 0:
        logger.warning("Enedis dépasse RTE sur %s heures (%.1f %% du mois)", nb_ratio_ko, part_ratio_ko * 100)


def colPartition(df_joined_meteo_rte_enedis):
    df_partionned = df_joined_meteo_rte_enedis.withColumn('year',f.year('heure_utc')).withColumn('month',f.month('heure_utc'))
    df_partionned = df_partionned.drop('nb_demi_heure','nb_departement')
    return df_partionned

def ecrire_parquet(df_partionned,bucket_name):
    path_gcs = f"gs://{bucket_name}/processed/harmonise"
    df_partionned.coalesce(1).write.mode('overwrite').partitionBy("code_region","year","month").parquet(path_gcs)
    logger.info(f"parquet écris dans {path_gcs}")


def traiter_mois(df_join_dep_meteo,df_rte,df_enedis,df_departements,df_station_meteo,region,bucket_name,debutmois):
    logger.info("traitement sur le mois %s sur la region %s",debutmois,region)
    df_filtrer_mois_rte = filtrer_mois(df_rte,debutmois,"date_heure")
    df_filtrer_mois_enedis = filtrer_mois(df_enedis,debutmois,"date_heure")
    df_filtrer_mois_meteo = filtrer_mois(df_join_dep_meteo,debutmois,'horodatage_utc')
    logger.info("filtrage sur le mois des sources terminé")

    controler_demi_heures_enedis(df_filtrer_mois_enedis,debutmois,region)

    df_trunc_date_rte = trunc_date_enedis_rte(df_filtrer_mois_rte)
    df_trunc_date_enedis = trunc_date_enedis_rte(df_filtrer_mois_enedis)

    df_rte_conso_mean =moyenne_rte(df_trunc_date_rte,region)

    df_enedis_moyenne = moyenne_enedis(df_trunc_date_enedis,region)

    df_meteo_moyenne_departement = moyenne_par_departement_meteo(df_station_meteo,df_filtrer_mois_meteo)

    df_meteo_moyenne_region = moyenne_par_region_meteo(df_meteo_moyenne_departement)
    logger.info("Les moyennes sont définies")
    controler_nb_departements(df_meteo_moyenne_region,df_departements)


    df_joined_meteo_rte_enedis = joindre_sources(df_meteo_moyenne_region,df_enedis_moyenne,df_rte_conso_mean)
    logger.info("jointure de toute les sources définies")
    df_joined_meteo_rte_enedis.cache()

    controle_finale(df_joined_meteo_rte_enedis,debutmois)
    logger.info("controle finale terminé")

    df_partionned = colPartition(df_joined_meteo_rte_enedis)

    ecrire_parquet(df_partionned,bucket_name)
    logger.info("les parquets ont été écrites")
    df_joined_meteo_rte_enedis.unpersist()











@click.command()
@click.option("--region",default="76",help="code de region")
@click.option("--bucket-name",default=BUCKET_NAME,help="nom du bucket ")
@click.option("--debutmois",default = "2026-01",help="debut du mois courant")
@click.option("--env",type=click.Choice(['local','cloud']),default='local',help="l'environnmemnt en local ou en cloud")
@click.option("--finmois",default=None, help="le mois où se termine la periode d'analyse")


def main(region,bucket_name,debutmois,env,finmois):
    handlers =  None
    if finmois is None:
        finmois = debutmois
    if env =='local':
            handlers = [logging.StreamHandler(),logging.FileHandler("harmonisation_Spark.log", encoding="utf-8"),]

    logging.basicConfig(level=logging.INFO,
                                        format= "%(asctime)s [%(levelname)s] %(message)s",
                                        datefmt="%Y-%m-%d %H:%M:%S",
                                        handlers=handlers)
    liste_mois = lister_mois(debutmois,finmois)
    mois_en_echec = []
    spark = configurer_spark(env)
    logger.info('Spark est configuré')

    try:
        df_meteo = lecture("meteo",spark,bucket_name)
        df_rte = lecture("rte_regional",spark,bucket_name)
        df_enedis = lecture("enedis",spark,bucket_name)
        logger.info('lecture de toute les sources terminé')
        df_departements = lister_departements(spark,region)
        
       
        


        df_join_dep_meteo = garder_departements_region(df_departements,df_meteo)
        df_join_dep_meteo.cache()
        df_station_meteo  = lister_stations_24h(df_join_dep_meteo)
        
        df_station_meteo.cache()
        controle_nb_station(df_station_meteo)

        for mois in liste_mois:
            try:
                traiter_mois(df_join_dep_meteo,df_rte,df_enedis,df_departements,df_station_meteo,region,bucket_name,mois)
            except Exception:
                logger.exception(f"le mois {mois} a provoqué une erreur, c'est un mois d'échec")
                mois_en_echec.append(mois)
        if len(mois_en_echec) > 0:
            raise ValueError(f"les mois en échecs sont : {mois_en_echec}")
        logger.info("Les fichiers parquets ont été écrites")
        df_join_dep_meteo.unpersist()
        df_station_meteo.unpersist()




       


    finally:
        spark.stop()

if __name__ == "__main__":
    main()
