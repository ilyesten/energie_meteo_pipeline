## Météo France
Choix : lecture du CSV en texte (sans schéma ni inferSchema) puis select + cast par nom sur les colonnes qu'on utilise. On ne consomme que ~8 colonnes sur ~200 et Météo-France ajoute des colonnes de temps en temps -> un schéma complet casserait le job pour des colonnes dont on se sert pas. Contrat sur ce qu'on consomme : si une colonne manque, le select plante (fail fast).
Pas d'inferSchema : il lit NUM_POSTE comme un nombre -> perd le 0 des départements 01 à 09.

Qualité :
- pour T, TN, TX : si code qualité == 2, la valeur devient null
- si T est null et que TN et TX ne le sont pas -> moyenne de TN et TX, t_imputee = vrai (sinon faux)
- si T est toujours null on supprime la ligne
- code 9 on le garde, à la relance du script (idempotence) il sera remplacé par la valeur validée
Contrôles dans le job (le job s'arrête avant d'écrire si ça rate) :
- aucune ligne avec QT == 2 et t_imputee = faux
- lignes avant - lignes après = nb de T nulles avant suppression (compté à part, sinon le contrôle ne contrôle rien)
Résultat dép. 31 (fichier au 29/11/2026) : 285 292 lignes lues, 17 imputées, 20 supprimées -> 285 272, mêmes chiffres qu'en phase 0 (les nouvelles lignes n'avaient aucune T manquante)
cache() sur le df après imputation : plusieurs count() + l'écriture repartent de là au lieu de relire le .gz sur GCS

## Le partitionnement
department / year / month. department : on localise les traitements par département, avec partitionOverwriteMode = dynamic retraiter le 31 n'efface pas les autres. year et month : les autres sources sont mensuelles, la jointure ne lira que le mois traité.
Le job lit tout le dossier du département ; à revoir avec un paramètre de période au chargement de l'historique.
Attention : à la relecture spark devine le type des partitions -> department lu en int (perte du 0, 2A/2B). Le lecteur doit imposer department en string.
Corse : NUM_POSTE commence par 20 alors que l'INSEE utilise 2A/2B, hors périmètre pour l'instant.

## RTE
Fuseau : l'API est appelée avec timezone=UTC -> date_heure arrive en UTC (+00:00), un simple cast suffit. Les colonnes date et heure restent en heure locale, elles servent juste au contrôle puis on les supprime.
Même en UTC il reste des défauts liés au changement d'heure, car RTE stocke une grille fixe de 48 demi-heures par jour en heure locale.
- mars (29/03/2026) : 2 lignes en trop -> lignes fictives (heure locale 02:00 / 02:30 qui n'existe pas) converties sur 01:00 / 01:30 UTC, en doublon avec les vraies
- règle : on convertit date_heure (UTC) en heure de Paris (from_utc_timestamp, toujours dans ce sens car l'heure locale -> UTC "répare" en silence une heure qui n'existe pas) et on garde seulement les lignes où ça correspond à la colonne heure -> 1488 lignes, plus de doublons
- pourquoi pas "garder la première" : sur la paire de 01:30 UTC les valeurs diffèrent (4708 fictive vs 4775 vraie), une règle arbitraire aurait pu garder la fausse
- à faire AVANT la jointure avec la grille, sinon les doublons sont dupliqués

### octobre (26/10/2025)
2 lignes manquantes : 00:00 et 00:30 UTC = 02:00 et 02:30 heure locale, la 1ère fois (heure d'été). L'heure 02:00-02:59 se produit 2 fois mais RTE ne l'a qu'une fois, l'API l'a mise sur la 2e occurrence (01:00 / 01:30 UTC).
Décision : on comble par interpolation, sinon il manque une heure pour la jointure avec météo et Enedis. 2 valeurs sur ~17 500 par an, flaguées.

Data spine (grille) :
- séquence de toutes les demi-heures du mois (sequence + explode), début inclus fin exclue (comme l'ingestion >= début et < fin), sinon on récupère le 1er du mois suivant
- crossJoin avec les régions -> grille avec la clé complète (région, date_heure). Dans le nb la région est en dur, dans le script ce sera l'argument --region
- jointure left grille -> données sur région ET date_heure -> 1488 lignes, les trous ont consommation null mais gardent leur région (sans la région dans la grille, les trous tombaient dans un groupe "région null" et l'interpolation ne trouvait rien)

Interpolation linéaire : droite entre la dernière valeur connue avant le trou (A) et la première après (B), fenêtres par région ordonnées par date_heure (last / first avec ignorenulls). Position = (heure - heure de A) / (heure de B - heure de A), en secondes. Valeur = A + (B - A) x position.
Octobre 2025 : 3214 MW à 23:30 et 3663 à 01:00 -> 3364 à 00:00 et 3513 à 00:30 (arrondis à l'entier comme les MW de RTE).
Hypothèse OK sur 1h30, mais la nuit n'est pas forcément stable : ici +449 MW, sûrement les ballons d'eau chaude en heures creuses. Limité si le trou est plus long ou tombe sur une montée de conso.
Colonnes gardées sur les lignes imputées : libelle_region (gardé, pourra venir du COG plus tard) et nature recopiés de la ligne d'avant, conso_imputee = vrai.
Contrôles : 1488 lignes, 0 consommation nulle, 2 conso_imputee à vrai.

À vérifier : la ligne vide du 1er janvier 2026 vue en phase 0 existe-t-elle encore avec l'ingestion en UTC ? Règle à garder dans le script : consommation nulle dans les données brutes -> logguée.

le lecteur devrai imposer un type string pour le code département   

## ENEDIS
### <36
Test début ou fin de demi-heure (Enedis vs RTE, janvier 2026)
- question : l'horodate Enedis veut dire début ou fin de la demi-heure ? Pas documenté.
- méthode : on joint Enedis ≤36 kVA et RTE sur la même heure, on calcule le ratio Enedis / RTE à chaque demi-heure. Si les deux sont bien alignées, le ratio bouge peu -> on compare son écart-type en décalant Enedis de 0, +30 et -30 min.
- résultat : -30 min = 0,0498 / aligné = 0,0457 / +30 min = 0,0446 -> le décalage +30 min colle un peu mieux
- donc Enedis daterait ses demi-heures 30 min plus tôt que RTE
- mais l'écart avec "aligné" est petit (2,5 %) -> pas encore sûr, à confirmer avec la corrélation des variations d'une demi-heure à l'autre
- au passage : les clients ≤36 kVA = 59 % de la conso RTE Occitanie en moyenne en janvier (entre 48 et 70 % selon l'heure)

Confirmation avec un 2e test (corrélation des variations)
- méthode : pour chaque source on calcule la variation de conso d'une demi-heure à l'autre (lag), puis on regarde si les deux bougent en même temps (corrélation) en décalant seulement Enedis de 0, +30 et -30 min. RTE ne bouge pas, c'est la référence.
- résultat : -30 min = 0,22 / aligné = 0,46 / +30 min = 0,74 -> +30 min de très loin
- les 2 tests (écart-type du ratio et corrélation) donnent la même réponse -> conclusion fiable
- donc la valeur Enedis à l'heure t correspond à la valeur RTE à t + 30 min : Enedis date ses demi-heures 30 min plus tôt que RTE
- probablement Enedis = début de la demi-heure et RTE = fin, mais le test montre seulement le décalage entre les deux, pas la convention de chacun
- décision : dans le job Enedis on décale l'horodate de +30 min pour l'aligner sur RTE
- la corrélation n'est pas à 1, normal : Enedis ≤36 kVA n'est qu'une partie de la conso RTE (les >36 kVA et les pertes réseau ont leurs propres variations)

### Ainsi on choisira de décaler les horodatages d'enedis de + 30min dans le job Spark Enedis, pas dans l'ingestion : raw/ reste tel que livré
### convention retenue :  convention du projet : date_heure suit RTE


- changement d'heure : pas de trou ni de doublon chez Enedis (oct 2025 et mars 2026 : 1488 horodates distinctes, 0 doublon), grâce au décalage +01:00 / +02:00 dans l'horodate -> pas de lignes fictives ni d'interpolation à faire, contrairement à RTE

### >36

enedis > 36 kVA, janvier 2026
- clé = horodate, code région, profil, secteur d'activité, plage (sans le secteur -> doublons)
- énergie en long (dépasse la limite d'un integer)
- total = P3 + P7, jamais les 7 plages (P3 et P7 sont déjà des sous-totaux)
- secret des affaires : seul le secteur S4 "Non affecté" est masqué, ~0,02 % de la conso -> négligeable, on logue le nb de valeurs masquées
- contrôle croisé : (Enedis ≤36 + >36, décalés +30 min) / RTE = 82 % en moyenne (76 à 90 %) en janvier 2026. Le reste = gros industriels raccordés directement à RTE, pertes réseau, distributeurs locaux autres qu'Enedis


## remarques 
- région : pas d'argument --region dans le job Spark Enedis, la région vient des données (l'ingestion filtre déjà la 76 via l'API)
- limite : le chemin raw n'a pas de dossier région -> si on ingère une 2e région, ses fichiers tombent dans le même dossier et le job lit les deux. Le contrôle "nb lignes = jours x 48" casserait -> il faudra un contrôle par région ou un filtre --region

