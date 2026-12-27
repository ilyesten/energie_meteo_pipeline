
METEO SOURCE 
Pour las temperatures, lorsque les la temperature est null, nous prenons la moyenne de la temperature max et min, si les deux manques ont supprime donc la temperature associé qui est nulle.
Pour T : 37 nulls, 17 remplis, 20 supprimer
imputation par la moyenne de TN et TX, erreur absolue moyenne de 0,5 °C mesurée sur les données où T est connue
la qualité : 96,6 % en code 1, 3,4 % en code 9, aucun douteux. Les données récentes peuvent être révisées, donc l’ingestion doit pouvoir les retraiter.
nb de ligne apres nettoyage : 275833 

Postes :
Nombre de postes en Haute Garonne : 22
lire NUM_POSTE comme du texte
aucun doublon en haute garonne 
stations + code géo INSEE
- fichier officiel des postes (POSTES_MF.csv) inaccessible 18 et 19/11 -> dim station construite depuis les fichiers météo (NUM_POSTE, nom, lat, lon, alti) + drop_duplicates
- 22 stations en haute-garonne, 1 seule ligne par NUM_POSTE (pas de station déplacée/renommée)
- pas de dates d'ouverture/fermeture du coup
- NUM_POSTE lu en int -> perd le 0 pour les dép 01 à 09 -> à lire en texte (zfill 8)
- dep = 2 premiers caractères de NUM_POSTE
- COG 2026 : garder DEP, REG, LIBELLE (dép) et REG, LIBELLE (rég), renommer les libellés pour éviter les _x/_y
- codes en texte (01, 2A/2B), coordonnées en float
- jointure en left depuis les stations : 22 stations, toutes une région, REG = 76 comme RTE et Enedis
- corse : stations en 20 vs 2A/2B à l'INSEE -> jointure qui foire, mais corse hors RTE de toute façon
- régions hors périmètre : corse + outre-mer
- to_csv sans l'index sinon colonne Unnamed: 0



Notes éCO2mix régional (Occitanie)

Période : du 1er janvier 2025 au 31 août 2026 (heure locale), au pas de 30 minutes. 2025 en données définitives, 2026 en consolidées.
Colonnes retenues : code INSEE région, région, nature, date-heure (UTC), consommation (MW).
Fuseau : Date - Heure est en heure locale avec décalage (+01:00 ou +02:00), convertie en UTC.
Ligne vide : 1 ligne entièrement vide le 1er janvier 2026 à 00 h 00 (jonction définitives/consolidées), supprimée. La colonne éolien contenait un - à la place d’une valeur.
Passage à l’heure d’été (30 mars 2025, 29 mars 2026) : RTE crée des lignes fictives à 02:00 et 02:30 en heure locale, qui deviennent des doublons en UTC. 4 lignes supprimées. Règle : sur les doublons UTC, supprimer les lignes dont l’heure locale commence par 02.
Passage à l’heure d’hiver (26 octobre 2025) : une heure UTC manque. Option à choisir : laisser le trou ou interpoler.
Vérification finale : 0 doublon, et seulement 2 trous, tous deux expliqués.
Pour le pipeline : les données consolidées deviennent définitives en milieu d’année suivante. L’ingestion doit donc pouvoir retraiter les mois récents.



Notes éCO2mix National (Occitanie)

que les données 2025 car en 2026 n'ont pas de données définitives 
jeu eco2mix-national-cons-def = que des données définitives -> s'arrête fin 2025. pas de 2026 dedans (consolidé), faudra prendre eco2mix-national-tr pour le récent
 2025 : 35040 lignes, pas 1/4 h à cause des prévisions RTE
 conso réalisée seulement à :00 et :30 -> 17520 valeurs. les NaN à :15 / :45 c'est normal, pas des manques -> lignes :15/:45 supprimées
 date en heure locale avec décalage (+01:00 / +02:00) -> converti en UTC avec to_datetime(utc=True)
 30/03/2025 heure d'été : lignes fictives 02:00 02:15 02:30 02:45 (heure locale), doublons en UTC -> supprimer parmi les doublons celles en 02:xx (4 lignes). attention garder les 03:xx = vraies mesures
 26/10/2025 heure d'hiver : trou d'1h en UTC, même pb que le régional
 résultat : 35040 -> 35036 (fictives) -> 17518 (minutes), 0 NaN conso
 colonnes gardées : Périmètre, Nature, Date et Heure, Consommation (MW), Prévision J-1 (MW)
 prévision J-1 = la référence à battre pour la partie prévision
 diff avec le régional : "Date et Heure" vs "Date - Heure", Périmètre au lieu du code INSEE, pas 1/4 h vs 1/2 h -> à harmoniser dans le pipeline
 piège : trier sur Date et Heure (UTC), pas sur Date





ENEDIS <36 MW>

enedis <= 36kVA, occitanie janvier 2026
- 122016 lignes = 1488 demi-heures x 82 combinaisons profil/plage
- total énergie en Wh par 1/2h (pas des MW comme RTE, à convertir)
- NaN = secret statistique (peu de points + indice "S"), pas des vrais manques -> jamais mettre 0
- P0: Total = total par profil (13 profils), pas total région
- PRO3/PRO4 masqués que dans le détail, ENT1 (+ENT2) masqué même au total
- ENT1 = 0,0018 % des points -> négligeable, conso région = somme des 12 totaux publiés
- courbes moyennes = conso par client moyen, pas utile pour nous
horodate convertie en UTC (format ISO avec +01:00/+02:00, comme RTE)
- grain = demi-heure x profil x plage x region -> clé unique (Horodate, Profil, Plage,region), 0 doublon
- énergie pas toujours mesurée : clients sans Linky = reconstituée par Enedis avec index + profil ajusté à la température -> une partie de la thermosensibilité vient du modèle Enedis (limite à mettre dans le README)
- ENT2 regroupé dans ENT1 par Enedis, seuil secret = 100 points mini
- publication tous les trimestres (max 31 j après la fin) -> pas besoin d'ingérer chaque mois
- horodate début ou fin de la 1/2h ? pas documenté -> à vérifier en croisant avec RTE (phase 3)
- note méthodo de 2018-2019, à garder en tête si des colonnes ont changé
phase 3 : convertir Wh/½ h → MW et comparer la somme Enedis ≤ 36 kVA à RTE Occitanie, même instant UTC


ENEDIS >36
enedis > 36kVA, occitanie janvier 2026
- 56 lignes par 1/2h = 2 profils x 7 plages x 4 secteurs
- plages : P3 = P1+P2 (36-250), P7 = P4+P5+P6 (>250) -> total = P3 + P7, jamais les 7 ensemble
- pas de total tous secteurs -> additionner les 4 secteurs
- secret des affaires : min 3 sites, aucun site > 85 %
- masqués : ENT3 / non affecté en P3 (2 sites, tjrs masqué) et en P7 (1 site en P4, publié seulement quand 0 site)
- pire cas : P3 2 x 0,25 MW = 0,5 MW (0,055 %), P7 1 MW (0,11 %) du total min ~900 MW -> négligeable
- valeurs publiées du segment P7 toutes à 0 -> inutilisables pour estimer son poids, d'où la borne
horodate convertie en UTC, 0 doublon sur la clé (horodate, profil, plage, secteur)



