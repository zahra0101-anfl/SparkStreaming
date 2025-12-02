# Lab 1: Réponses aux questions

## Part 2: Checkpoint Questions

### Q1: What's the fundamental difference between batch and streaming DataFrames?

**Réponse :**
La différence fondamentale réside dans le modèle d'exécution :

- Batch DataFrame : Représente un ensemble de données fixe et complet. La requête s'exécute une fois et retourne des résultats finaux. Toutes les données existent avant le début du traitement.

- Streaming DataFrame : Représente une table non bornée qui grandit continuellement. La requête s'exécute en continu, traitant les nouvelles données au fur et à mesure qu'elles arrivent. L'API est la même mais le modèle d'exécution diffère.

Analogie :
- Batch : Lire un livre entier d'un coup
- Streaming : Lire un flux continu d'articles de journaux

### Q2: Why must we define schema explicitly for file streams? What problem does this solve?

**Réponse :**
Il y a deux raisons principales :

1. Absence de données initiales : Lorsque la requête streaming démarre, le répertoire peut être vide. Spark ne peut pas inférer le schéma à partir de fichiers qui n'existent pas encore.

2. Consistance du schéma : Les fichiers futurs peuvent avoir des structures différentes. En définissant le schéma explicitement, on garantit que tous les fichiers seront traités avec la même structure, ce qui évite les erreurs ou les incohérences entre les micro-batches.

Problème résolu : Sans schéma explicite, la requête échouerait au démarrage ou produirait des résultats incohérents lorsque de nouveaux fichiers avec des structures différentes arriveraient.

### Q3: How does `maxFilesPerTrigger: 1` relate to micro-batch processing from theory?

**Réponse :**
Cette option implémente directement le concept de micro-batch processing :

1. ontrôle de la taille du batch** : Chaque fichier devient un micro-batch distinct
2. Processus : Spark traite 1 fichier → applique les transformations → écrit la sortie → met à jour le checkpoint → attend le fichier suivant
3. Équilibre : `maxFilesPerTrigger: 1` offre un bon équilibre entre :
   - Latence faible (chaque fichier traité rapidement)
   - Garanties exactly-once (checkpoint après chaque batch)
   - Prédictibilité (plus facile à déboguer)

Alternative : Une valeur plus élevée (ex: 5) traiterait 5 fichiers par batch, ce qui augmente le débit mais aussi la latence et la consommation mémoire.


## Part 3: Checkpoint Questions

### Q4: At what point in the code above has any data been processed?

**Réponse :**
Aucune donnée n'est traitée dans le code de la Part 3 !

Toutes les opérations (filter, withColumn, select) sont **lazy** :
- Elles définissent seulement le **plan d'exécution logique**
- Aucune donnée n'est lue depuis le système de fichiers
- Aucune transformation n'est appliquée

Le traitement ne commence qu'avec l'appel à **`.start()`** dans la Part 4.

### Q5: If a batch file contains 5 orders but only 2 have amount > $100, how many rows will appear in `high_value_orders` for that batch?

**Réponse :**
 lignes, seulement passeront le filtre.

Processus pour ce micro-batch :
1. Lecture du fichier : 5 lignes entrent dans `orders_stream`
2. Application du filtre `amount > 100` : 2 lignes passent
3. Les 3 autres lignes sont éliminées
4. Les transformations suivantes (categorization, tax) ne voient que les 2 lignes filtrées

### Q6: Can you chain multiple `.withColumn()` calls? How would you add both tax AND a discount column?

**Réponse :**
Oui, on peut chaîner les transformations car chaque `.withColumn()` retourne un nouveau DataFrame.

