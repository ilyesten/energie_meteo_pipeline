
Meteo france 
Pour les sources de méteo france , pour chaque colonne, on va établir un contrat strict pour la vérification de type pour chacune d'entre elles. --> pour éviter les erreurs silencieuses. car un schema csv s'applique par position et non par nom, ajout de enforceSchema = False , si une colonne de plus est ajouté spark va bloquer le job car contrat pas respecté (protection)

donc on regarde pour chaque colonne sa qualité , si c'est code == 2, ça devient nulle
si t est null est que tn et tx ne le sont pas --> moyenne 
si t est toujours null on supprime la ligne 
t_imputee vaut vrai qd on fait la moyenne pr calculer T, sinon il vaut Faux 
code 9 on le garde quand on relancera le script --> idempotence , elle sera remplacé par une valeur validée 





## Le partionnement 
On fait department , car ce qui nous permet d'avoir une meilleure vue d'ensemble dans le bucket, on localise les traitments par départments, et year et month, les autres sources sont en mensuels, ce qui nous permettrait de ne lire que le mois traité