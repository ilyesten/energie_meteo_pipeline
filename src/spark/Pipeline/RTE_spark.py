from pyspark.sql import SparkSession, functions as f , Window
import logging
from config import BUCKET_NAME
from utils import configurer_spark,moisCalc,extr_year_month,lister_mois
import click
from datetime import datetime

logger = logging.getLogger(__name__)


def lecture(spark,region,bucket_name,debut_mois):
    year,month = extr_year_month(debut_mois)
    
    df_raw = spark.read.csv(f"gs://{bucket_name}/raw/rte_regional/region={region}/year={year}/month={month}",sep=';',header=True)
    return df_raw


def cast(df_raw):
    df_cast = df_raw.select(df_raw['code_insee_region'].cast('string'),
                    df_raw['libelle_region'].cast('string'),
                    df_raw['nature'].cast('string'),
                    df_raw['date_heure'].cast('timestamp'),
                    df_raw['consommation'].cast('integer'),
                    df_raw['heure'].cast('string'))
                    
    return df_cast

def sup_ligne_fictive(df_cast):
    
    
    df_h_local = df_cast.withColumn("date_heure_local",f.from_utc_timestamp('date_heure',tz="Europe/Paris"))\
                                    .withColumn("date_heure_local",f.date_format('date_heure_local',format='HH:mm'))

    df_clean = df_h_local.filter(f.col("date_heure_local")==f.col("heure"))
    df_clean = df_clean.drop(*['heure','date_heure_local'])


    return df_clean


def controler_fictive(df_cast,df_clean):
    nb_ligne_avant = df_cast.count()
    nb_ligne_apres = df_clean.count()
    nb_ligne_supp = nb_ligne_avant- nb_ligne_apres
    if nb_ligne_supp >2: # le seuil 2 vaut que pour une region 
        logger.warning("Annomalies :  nombre de lignes supprimées %s : ",nb_ligne_supp)
    df_doublon = df_clean.groupBy(["code_insee_region","date_heure"]).count().filter(f.col('count')>1)
    nb_doublon = df_doublon.count()

    logger.info(" nombre de lignes supprimées %s : ",nb_ligne_supp)

    if nb_doublon>0 :
        raise ValueError(f"problème d'unicité de clé après suppressions des lignes fictives avec {nb_doublon} doublons")





def construire_grille(spark, moisDebut, region):
    moisFin =moisCalc(moisDebut)
    # Construction de la grille
    df_date = spark.createDataFrame([(moisDebut,moisFin)],["MoisDebut","MoisFin"])
    df_date = df_date.withColumn('MoisDebut',f.col('MoisDebut').cast('timestamp')).withColumn('MoisFin',f.col('MoisFin').cast('timestamp'))
    df_date_seq = df_date.withColumn("toute_les_30_minutes",f.sequence(f.col('MoisDebut'),f.col("MoisFin"),f.expr("INTERVAL 30 MINUTE")))
    df_date_ex = df_date_seq.withColumn("dates_precises",f.explode('toute_les_30_minutes'))
    df_date_ex = df_date_ex.filter(f.col('dates_precises')< f.col("MoisFin") )
    df_date_precise = df_date_ex.select("dates_precises")
    # on construit le df des regions pour la grille avec le cross  join avec df des dates
    df_reg = spark.createDataFrame([(region,)],['code_insee_region'])
    df_grille = df_date_precise.crossJoin(df_reg)
    df_grille_date_precise = df_grille.withColumn("date_heure",f.col("dates_precises"))
    df_grille_date_precise = df_grille_date_precise.drop("dates_precises")
    return df_grille_date_precise


def completer_grille(df_grille_date_precise, df_clean):
    # on comble grâce à la jointure les dataes qui n'étaient pas présente, mais leurs conso est toujours null
    df_fill_wt_imp = df_grille_date_precise.join(df_clean,on=['date_heure','code_insee_region'],how='left')
    return df_fill_wt_imp


def creer_fenetres(df_fill_wt_imp):
    # les fenetres 
    fentre_arrierre = Window.partitionBy(df_fill_wt_imp['code_insee_region']).orderBy(df_fill_wt_imp['date_heure']).rowsBetween(Window.unboundedPreceding,Window.currentRow)
    fenetre_avant =  Window.partitionBy(df_fill_wt_imp['code_insee_region']).orderBy(df_fill_wt_imp['date_heure']).rowsBetween(Window.currentRow,Window.unboundedFollowing)
    return fentre_arrierre, fenetre_avant


def imputer_consommation(df_fill_wt_imp, fentre_arrierre, fenetre_avant):
    #la colonne aide pour les dates lorsquon fait f.last ou first, ça nous prenne pas une date null 
    df_col_aide = df_fill_wt_imp.withColumn("date_mesure",f.when(f.col("consommation").isNotNull(),f.col('date_heure')).otherwise(None))
    # On crée les colonnes pour faire l'interpolation 
    df_fill = df_col_aide\
                .withColumn("date_A",f.last('date_mesure',ignorenulls=True).over(fentre_arrierre)).withColumn('conso_A',f.last('consommation',ignorenulls=True).over(fentre_arrierre))\
                .withColumn("date_B",f.first('date_mesure',ignorenulls=True).over(fenetre_avant)).withColumn('conso_B',f.first('consommation',ignorenulls=True).over(fenetre_avant))
    df_fill = df_fill.withColumn('conso_A',f.col('conso_A').cast('double')).withColumn('conso_B',f.col('conso_B').cast('double'))
    #Interpolation
    condition_interpolation = f.col('consommation').isNull()            
    par_temps = ((f.col('date_heure').cast('long') - f.col('date_A').cast('long')) /  (f.col('date_B').cast('long') - f.col('date_A').cast('long')) )
    conso_A = (f.col("conso_A"))
    conso_B = (f.col("conso_B"))
    calcule_interpolation = conso_A +(conso_B-conso_A)  * par_temps
    df_flag_interp = df_fill.withColumn("conso_imputee",f.when(condition_interpolation, True).otherwise(False))
    
    df_interp= df_flag_interp.withColumn('consommation',f.when(f.col('conso_imputee'),calcule_interpolation).otherwise(f.col('consommation')))
    df_flag_interp = df_interp.withColumn('consommation',f.round(f.col('consommation'))) 
    df_flag_interp = df_flag_interp.withColumn('consommation',f.col('consommation').cast('integer'))
    return df_flag_interp


def recopier_libelles(df_flag_interp, fentre_arrierre):
    df_complete = df_flag_interp.withColumn("nature",f.last('nature',ignorenulls=True).over(fentre_arrierre))\
                                .withColumn("libelle_region",f.last('libelle_region',ignorenulls=True).over(fentre_arrierre))
    df_final = df_complete.drop(*['date_mesure','date_A','conso_A','date_B','conso_B'])
    return df_final


def interpoler(df_clean,spark,moisDebut,region):
    df_grille_date_precise = construire_grille(spark, moisDebut, region)
    df_fill_wt_imp = completer_grille(df_grille_date_precise, df_clean)
    fentre_arrierre, fenetre_avant = creer_fenetres(df_fill_wt_imp)
    df_flag_interp = imputer_consommation(df_fill_wt_imp, fentre_arrierre, fenetre_avant)
    df_final = recopier_libelles(df_flag_interp, fentre_arrierre)
    return df_final

def controle_finale(df_final,debut_mois):
    mois_fin = moisCalc(debut_mois)
    mois =  datetime.strptime(debut_mois,"%Y-%m")
    mois_suivant = datetime.strptime(mois_fin,"%Y-%m")
    nb_jour = mois_suivant-mois
    nb_jour = nb_jour.days
    nb_ligne_attendu = nb_jour * 24 * 60 / 30 
    nb_ligne = df_final.count()


    if nb_ligne_attendu != nb_ligne:
        raise ValueError(f"Le nombre de lignes attendu : {nb_ligne_attendu} est différent du nombre de ligne actuel : {nb_ligne}")
   
    logger.info("Cohérence du nombre de ligne attendu %s : ",nb_ligne)
    if df_final.filter(f.col("consommation").isNull()).count() >0:
        raise ValueError("Problème d'imputation des consommations ")
    logger.info('Nombre de ligne imputee   :%s', df_final.filter(f.col("conso_imputee")).count())


def colPartition(df_final):
    df_partionned = df_final.withColumn('month',f.month('date_heure'))\
                                    .withColumn('year',f.year('date_heure'))
    return df_partionned





def writeParquet(df_final,bucket_name):
    chemin_gcs_process = f"gs://{bucket_name}/processed/rte_regional/"
    df_final.write.mode('overwrite').partitionBy('code_insee_region','year','month').parquet(chemin_gcs_process)
    logger.info("parquet écrit dans %s ", chemin_gcs_process)


def traiter_mois(spark,region,bucket_name,debutmois):
    logger.info("en cours, le traitement du mois suivant %s :",debutmois)
    df_raw = lecture(spark,region,bucket_name,debutmois)
    df_cast = cast(df_raw)
    df_cast.cache()

    df_clean = sup_ligne_fictive(df_cast)
    controler_fictive(df_cast,df_clean)

    df_final = interpoler(df_clean,spark,debutmois,region)
    controle_finale(df_final,debutmois)
    df_partionned = colPartition(df_final)
    writeParquet(df_partionned,bucket_name)
    df_cast.unpersist()


@click.command()
@click.option('--region',default = "76",help="code de region ")
@click.option('--bucket-name',default = BUCKET_NAME,help = "le nom du bucket")
@click.option('--debutmois',default = "2025-10",help = "le debut du mois")
@click.option("--env",type=click.Choice(['local','cloud']),default='local',help="l'environnmemnt en local ou en cloud")
@click.option("--finmois",default=None, help="le mois où se termine la periode d'analyse")

def main(region,bucket_name,debutmois,env,finmois):
    handlers =  None
    if finmois is None:
        finmois = debutmois
    if env =='local':
         handlers = [logging.StreamHandler(),logging.FileHandler("RTE_Spark.log", encoding="utf-8"),]

    logging.basicConfig(level=logging.INFO,
                                        format= "%(asctime)s [%(levelname)s] %(message)s",
                                        datefmt="%Y-%m-%d %H:%M:%S",
                                        handlers=handlers)
    liste_mois = lister_mois(debutmois,finmois)
    mois_en_echec = []
    spark = configurer_spark(env)
    logger.info('Spark est configuré')

    try : 
        for mois in liste_mois:
            try:
                traiter_mois(spark,region,bucket_name,mois)
            except Exception:
                logger.exception(f"le mois {mois} a provoqué une erreur, c'est un mois d'échec")
                mois_en_echec.append(mois)
        if len(mois_en_echec) > 0:
            raise ValueError(f"les mois en échecs sont : {mois_en_echec}")
        logger.info("Les fichiers parquets ont été écrites")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
        
