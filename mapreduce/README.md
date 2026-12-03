# B5 – Comparatif MapReduce vs PySpark (pluie moyenne par région et par mois)

## Fichiers

- `mapper.py` / `reducer.py` : implémentation Hadoop Streaming (entrée CSV ou JSON sur `stdin`).
- `spark_pluie_moyenne.py` : implémentation équivalente en PySpark DataFrame.
- `benchmark.py` : exécute les deux versions sur un même jeu de données et vérifie l'égalité des résultats.

## Exécution

### Hadoop Streaming (cluster)
```bash
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -files mapreduce/mapper.py,mapreduce/reducer.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input /datalake/silver/mesures_meteo_csv \
  -output /datalake/gold/mr_pluie_moyenne
```

### Benchmark local (Python + PySpark)
```bash
PYTHONPATH=. python3 -m mapreduce.benchmark
```

## Mesures comparatives (20 000 lignes, 12 groupes région × mois)

| Version | Lignes de code (hors commentaires) | Temps mesuré (s) | Résultats identiques |
|---------|------------------------------------|------------------|----------------------|
| MapReduce (`mapper.py` + `reducer.py`) | 68 | 0,0283 s (pipeline Python en mémoire) | Oui |
| PySpark (`spark_pluie_moyenne.py`) | 24 | 5,5723 s (inclut l'initialisation JVM/Spark local) | Oui |

- **Concision** : PySpark réduit le volume de code de ~65 % (24 lignes contre 68).
- **Performance** : Sur un petit jeu de données en local, le surcoût de démarrage JVM de Spark domine ; à grande échelle sur HDFS (plusieurs Go / millions de lignes), Spark évite les écritures disque intermédiaires entre étapes Map et Reduce.
