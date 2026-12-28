from pyspark.sql import SparkSession, functions as f 
import logging
from config import BUCKET_NAME
from utils import configurer_spark
import click


logger = logging.getLogger(__name__)



def lecture(spark,department,bucket_name):
    df_raw = spark.read.csv(f"gs://{bucket_name}/raw/meteo/department={department}",sep=';',header=True)

    return df_raw

def cast_type(df_raw):
    new_df_met = df_raw.select(df_raw['NUM_POSTE'].cast('string'),
                            df_raw['NOM_USUEL'].cast('string'),
                            df_raw['LAT'].cast('double'),
                            df_raw['AAAAMMJJHH'].cast('string'),
                            df_raw['LON'].cast('double'),
                            df_raw['ALTI'].cast('long'),
                            df_raw['T'].cast('double'),
                            df_raw['TN'].cast('double'),
                            df_raw['TX'].cast('double'),
                            df_raw['QT'].cast('integer'),
                            df_raw['QTN'].cast('integer'),
                            df_raw['QTX'].cast('integer'), 
                            ).withColumn('horodatage_utc',f.to_timestamp('AAAAMMJJHH',"yyyyMMddHH"))
    df_casted = new_df_met.drop('AAAAMMJJHH')
    return df_casted



def quality(df_casted):
    df_met_code = df_casted.withColumn('T',f.when(f.col('QT')== 2,f.lit(None)).otherwise(f.col('T')))\
                    .withColumn('TN',f.when(f.col('QTN')==2,f.lit(None)).otherwise(f.col('TN')))\
                    .withColumn('TX',f.when(f.col('QTX')==2,f.lit(None)).otherwise(f.col('TX')))
    return df_met_code

def immputation_temperature(df_met_code):
    condition_peut_imputer = (f.col('T').isNull() ) & (f.col('TN').isNotNull()) & (f.col('TX').isNotNull())
    df_met_moyenneT = df_met_code.withColumn('t_imputee',f.when(condition_peut_imputer,True).otherwise(False))\
                                 .withColumn('T',f.when(condition_peut_imputer,(f.col('TX') + f.col('TN'))/2).otherwise(f.col('T')))
    return df_met_moyenneT

def remove_T_null(df_met_moyenneT):
    df_met_supNull = df_met_moyenneT.dropna(subset=["T"])
    return df_met_supNull



def controle_imputaton(df_met_supNull):
    nb_qt_false = df_met_supNull.filter((f.col('QT')==2)&(~f.col("t_imputee"))).count()
    if nb_qt_false > 0 :
        raise ValueError(f"il y a {nb_qt_false} lignes où il y a qt == code 2 et l'imputation est False")
    logger.info("controle passé avec le nombre de QT quint ont un code ==2 et n'est pas impute ==  %s",nb_qt_false)

def control_nb_row(df_met_supNull,df_met_moyenneT):
    nb_t_null = df_met_moyenneT.filter(f.col("T").isNull()).count()
    nb_row_before_rm = df_met_moyenneT.count()
    nb_row_after_rm = df_met_supNull.count()
    lignes_soustraites = nb_row_before_rm-nb_row_after_rm
    if (lignes_soustraites) != nb_t_null:
        raise ValueError(f"Bilan des lignes incorrect : avant suppression = {nb_row_before_rm}, après = {nb_row_after_rm}, supprimées = {lignes_soustraites}, attendues (T nulles) = {nb_t_null}.")
    logger.info(f"aucune erreur de lignes car {lignes_soustraites} == {nb_t_null} ")




def colPartition(df_met_supNull):
    df_partionned = df_met_supNull.withColumn('department',f.substring('NUM_POSTE',1,2))\
                                    .withColumn('year',f.year('horodatage_utc'))
    return df_partionned

def controler_departement( df_partionned,departement_attendu):
    nb_diff = df_partionned.filter(f.col("department") != departement_attendu).count()
    if nb_diff>0:
        raise ValueError(f"Erreur d'exctraction de la valeur du département, la valeur attendu est {departement_attendu} qui est {nb_diff} fois ")
    logger.info(f"La valeur département est valide avec {nb_diff}")
    



def writeParquet(df_partionned,bucket_name):
    chemin_gcs_process = f"gs://{bucket_name}/processed/meteo"
    df_partionned.write.mode('overwrite').partitionBy('department','year').parquet(chemin_gcs_process)
    logger.info("parquet écrit dans %s ", chemin_gcs_process)



def traiter_departement(spark,department,bucket_name):
    logger.info("traitement du departement %s :",department)
     
    df_raw = lecture(spark,department,bucket_name)


    df_casted = cast_type(df_raw)


    df_met_code = quality(df_casted)


    df_met_moyenneT = immputation_temperature(df_met_code)
    df_met_moyenneT.cache()


    df_met_supNull = remove_T_null(df_met_moyenneT)

    controle_imputaton(df_met_supNull)

    control_nb_row(df_met_supNull,df_met_moyenneT)
    df_partionned = colPartition(df_met_supNull)
    controler_departement(df_partionned,department)
    writeParquet(df_partionned,bucket_name)

    df_met_moyenneT.unpersist()

@click.command()
@click.option('--department',default = "31",help="liste  du ou des codes département des Postes de Méteo France")
@click.option('--bucket-name',default = BUCKET_NAME,help = "le nom du bucket")
@click.option("--env",type=click.Choice(["local","cloud"]),default="local",help="type d'environnement de l'execution")

def main(department, bucket_name,env): 
    handlers = None
    if env == "local":
        handlers = [logging.StreamHandler(),logging.FileHandler("MetoeFrance_Spark.log", encoding="utf-8"),]
    logging.basicConfig(level=logging.INFO,
                                    format= "%(asctime)s [%(levelname)s] %(message)s",
                                    datefmt="%Y-%m-%d %H:%M:%S",
                                    handlers=handlers,)
    spark = configurer_spark(env)
    logger.info('Spark est configuré')
    liste_departement = department.split(',')
    dep_echec = []
    try:
        for dep in liste_departement:
            try:
                traiter_departement(spark,dep,bucket_name)
            except Exception:
                        logger.exception(f"le departement {dep} a provoqué une erreur, c'est un departement d'échec")
                        dep_echec.append(dep)    
        if len(dep_echec) > 0:
                raise ValueError(f"les mois en échecs sont : {dep_echec}") 
        
    finally:
        spark.stop()






if __name__ == "__main__":
    main()


