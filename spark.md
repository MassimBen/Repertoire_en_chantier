### L’idée générale

L’article montre comment lancer **PySpark dans Google Colab**, puis consulter **Spark UI** — l’interface qui affiche les tâches, étapes et jobs exécutés par Spark. Dans Colab, Spark tourne localement dans la machine virtuelle du notebook. Pour ouvrir son interface depuis votre navigateur, l’article utilise **ngrok**, qui crée un tunnel public temporaire vers Colab. ([levelup.gitconnected.com](https://levelup.gitconnected.com/launch-spark-on-google-colab-and-connect-to-sparkui-342cad19b304?gi=d70beacaa31b))

### Étapes dans Colab

Ouvrez un nouveau notebook Colab et exécutez les cellules **dans l’ordre**.

#### 1. Installer PySpark

L’article installe aussi `findspark` et `pyngrok`. Pour un démarrage simple, vous pouvez installer les trois :

```python
%pip install -q pyspark findspark pyngrok
```

PySpark s’installe via `pip`. Si l’installation est terminée mais que l’import échoue, redémarrez l’environnement d’exécution de Colab, puis reprenez à l’étape suivante. ([spark.apache.org](https://spark.apache.org/docs/latest/api/python/getting_started/install.html?highlight=installed&utm_source=openai))

#### 2. Créer une session Spark

```python
import findspark
findspark.init()

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("testColab")
    .master("local[*]")
    .getOrCreate()
)

print(spark.version)
```

- `SparkSession` est le point d’entrée pour utiliser Spark avec Python.
- `local[*]` demande à Spark d’utiliser les cœurs disponibles sur **la machine Colab**, pas de créer un cluster distant.
- `findspark.init()` aide à repérer Spark dans l’environnement, comme dans l’article.

Pour vérifier que Spark fonctionne :

```python
data = [("Alice", 28), ("Bob", 35), ("Chloé", 22)]
df = spark.createDataFrame(data, ["nom", "age"])

df.show()
```

#### 3. Ouvrir Spark UI avec ngrok (facultatif)

Spark UI est normalement accessible sur le port `4040`, mais ce port se trouve dans l’environnement distant de Colab. Le tunnel ngrok fournit une adresse temporaire accessible depuis votre navigateur. L’article demande de créer un compte ngrok et d’utiliser son **authtoken**. ([levelup.gitconnected.com](https://levelup.gitconnected.com/launch-spark-on-google-colab-and-connect-to-sparkui-342cad19b304?gi=d70beacaa31b))

Exécutez cette cellule et collez le token lorsque Colab le demande :

```python
from pyngrok import ngrok, conf
from getpass import getpass

conf.get_default().auth_token = getpass("Collez votre authtoken ngrok : ")

tunnel = ngrok.connect(4040, "http")
print(tunnel.public_url)
```

Ouvrez l’adresse affichée. **Ne partagez pas cette adresse** : pendant que le tunnel est actif, elle donne accès à l’interface Spark UI de votre session.

> **Sécurité :** ne mettez pas votre authtoken directement dans une cellule que vous partagez ou publiez. Utilisez la saisie masquée ci-dessus et ne partagez pas le notebook avec le token enregistré.

#### 4. Lancer un calcul et observer l’interface

Spark UI ne montrera des détails intéressants qu’après l’exécution d’un job. Par exemple :

```python
df.groupBy("age").count().show()
```

Puis retournez sur la page Spark UI et actualisez-la si nécessaire. Vous pourrez y voir l’application et les jobs associés.

#### 5. Lire un fichier Parquet correctement

L’article prend un fichier `.parquet`, mais le lit avec `spark.read.csv(...)` : ce n’est pas le bon lecteur pour ce format. Utilisez plutôt `spark.read.parquet(...)` :

```python
url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-07.parquet"

df_taxi = spark.read.parquet(url)

print("Nombre de lignes :", df_taxi.count())
df_taxi.show(5)
```

### À retenir

- **PySpark** sert à écrire et exécuter du code Spark en Python.
- **Spark UI** sert à observer l’exécution et à diagnostiquer les jobs.
- **ngrok** est utile uniquement si vous voulez ouvrir Spark UI depuis le navigateur; vous pouvez faire des calculs Spark sans lui.
- Cette configuration est adaptée à l’apprentissage et aux petits essais. Colab reste une seule machine temporaire, pas un cluster Spark robuste pour de gros traitements. L’article vise lui aussi surtout les tests rapides et l’apprentissage. ([levelup.gitconnected.com](https://levelup.gitconnected.com/launch-spark-on-google-colab-and-connect-to-sparkui-342cad19b304?gi=d70beacaa31b))




Oui, **sans ngrok**, vous pouvez essayer le proxy intégré à Colab pour ouvrir Spark UI. Le port par défaut est `4040`. Dans Colab, la fonction `serve_kernel_port_as_iframe` est préférable à `serve_kernel_port_as_window`, cette dernière étant signalée comme obsolète. ([github.com](https://github.com/googlecolab/colabtools/blob/main/google/colab/output/_util.py?utm_source=openai))

Après avoir créé votre session Spark et exécuté au moins une commande, lancez cette cellule :

```python
from google.colab import output

output.serve_kernel_port_as_iframe(4040, path="/jobs/")
```

Si Spark a choisi un autre port — par exemple parce que `4040` était déjà occupé — vérifiez le port indiqué dans les journaux de démarrage, puis remplacez `4040` dans le code.

**À noter :** l’accès via le proxy Colab peut ne pas fonctionner selon le navigateur ou les changements de sécurité de Colab. L’API de Colab avertit que l’ancienne méthode d’ouverture dans un nouvel onglet peut être affectée par ces changements. ([github.com](https://github.com/googlecolab/colabtools/issues/4738?utm_source=openai)) Si l’iframe ne s’affiche pas, vous pouvez toujours consulter Spark UI dans les journaux ou utiliser un tunnel comme ngrok.



# Arrêter la session Spark
spark.stop()

# Vérifier qu'elle est bien arrêtée : cette commande devrait échouer
spark.range(1).show()

# Redémarrer Spark
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("MonApplication")
    .master("local[*]")
    .getOrCreate()
)

# Vérifier que la nouvelle session fonctionne
spark.range(5).show()
