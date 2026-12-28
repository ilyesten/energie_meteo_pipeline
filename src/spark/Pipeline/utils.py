from pyspark.sql import SparkSession, functions as f 
import logging
from config import CONNECTEUR 
from datetime import datetime





def configurer_spark(env= "local"):
    builder = SparkSession.builder.appName('energie_meteo')\
    .config("spark.sql.session.timeZone","UTC").config('spark.sql.sources.partitionOverwriteMode','dynamic').config('spark.sql.shuffle.partitions', '8')
    if env =="local":
        builder = builder.config('spark.jars',str(CONNECTEUR)).master('local[*]').config('spark.hadoop.fs.gs.impl','com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem')\
                                .config('spark.hadoop.fs.AbstractFileSystem.gs.impl','com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS')\
                                    .config('spark.hadoop.fs.gs.auth.type',"APPLICATION_DEFAULT")

    spark = builder.getOrCreate()
    return spark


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



def extr_year_month(debut_mois):
    split_mois = debut_mois.split('-')
    year = split_mois[0]
    month = split_mois[1]
    return year,month


def calculer_nb_jour(debutmois,moisFin):
    mois_actu = datetime.strptime(debutmois,"%Y-%m")
    mois_suivant = datetime.strptime(moisFin,"%Y-%m")
    nb_jour = mois_suivant - mois_actu
    nb_jour = nb_jour.days
    return nb_jour



def lister_mois(debutmois,finmois):
    liste_mois = []
    mois =debutmois
    if finmois < debutmois:
        raise ValueError("la date de début doit être inférieur ou égale à la date de fin")
    while mois<=finmois:
        liste_mois.append(mois)
        mois = moisCalc(mois)

    return liste_mois

