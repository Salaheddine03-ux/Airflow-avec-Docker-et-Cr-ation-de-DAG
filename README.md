# TP2 : Installation d'Apache Airflow avec Docker et Creation de DAG

## Table des matieres

1. [Introduction](#introduction)
2. [Partie A : Installation d'Apache Airflow avec Docker](#partie-a--installation-dapache-airflow-avec-docker)
3. [Partie B : Creation d'un DAG](#partie-b--creation-dun-dag)
4. [Partie C : Arret d'Airflow](#partie-c--arret-dairflow)
5. [Conclusion](#conclusion)

---

## Introduction

Apache Airflow est une plateforme open source de gestion de workflows. Elle permet de programmer, planifier et surveiller des pipelines de donnees de maniere programmatique en Python. Dans ce TP, nous allons installer Airflow a l'aide de Docker et creer notre premier DAG (Directed Acyclic Graph).

### Concepts cles d'Apache Airflow

| Concept | Description |
|---------|-------------|
| **DAG** | Directed Acyclic Graph - Un ensemble de taches organisees avec des dependances |
| **Operator** | Definit une unite de travail (PythonOperator, BashOperator, etc.) |
| **Task** | Une instance d'un Operator dans un DAG |
| **Sensor** | Un type special d'Operator qui attend qu'une condition soit remplie |
| **Executor** | Mecanisme d'execution des taches (Sequential, Local, Celery, etc.) |
| **Scheduler** | Composant qui declenche les workflows et soumet les taches |
| **Web UI** | Interface graphique pour visualiser et gerer les DAGs |

### Architecture d'Apache Airflow

```
+----------------------------------------------------------+
|                    APACHE AIRFLOW                         |
+----------------------------------------------------------+
|                                                          |
|  +-------------+    +-------------+    +-------------+   |
|  |             |    |             |    |             |   |
|  |  Web Server |    |  Scheduler  |    |  Executor   |   |
|  |  (UI/API)   |    |             |    |             |   |
|  +------+------+    +------+------+    +------+------+   |
|         |                  |                  |          |
|         +------------------+------------------+          |
|                            |                             |
|                    +-------+-------+                     |
|                    |   Metadata    |                     |
|                    |   Database    |                     |
|                    +---------------+                     |
|                                                          |
+----------------------------------------------------------+
|                     DAGs Folder                           |
|              (Fichiers Python .py)                        |
+----------------------------------------------------------+
```

---

## Partie A : Installation d'Apache Airflow avec Docker

### Etape 1 : Pre-requis

Avant de commencer, assurez-vous d'avoir installe les outils suivants :

- **Docker Desktop** : [Telecharger Docker Desktop](https://www.docker.com/products/docker-desktop/)
- **Visual Studio Code** : [Telecharger VS Code](https://code.visualstudio.com/)
- **Git** : [Telecharger Git](https://git-scm.com/)

![Installation de Docker Desktop](screenshots/docker_desktop_installation.png)

### Etape 2 : Verification de Docker

Ouvrez un terminal et verifiez que Docker est bien installe :

```bash
docker --version
```

Resultat attendu :
```
Docker version 24.x.x, build xxxxxxx
```

```bash
docker-compose --version
```

Resultat attendu :
```
Docker Compose version v2.x.x
```

![Verification Docker](screenshots/docker_version.png)

### Etape 3 : Creation de la structure du projet

Creez un nouveau dossier pour le projet et ouvrez-le dans VS Code :

```bash
mkdir Airflow-avec-Docker-et-Creation-de-DAG
cd Airflow-avec-Docker-et-Creation-de-DAG
code .
```

La structure du projet sera la suivante :

```
Airflow-avec-Docker-et-Creation-de-DAG/
|
|-- Dockerfile
|-- docker-compose.yml
|-- dags/
|   |-- welcome_dag.py
|-- screenshots/
|-- README.md
```

![Structure du projet dans VS Code](screenshots/structure_projet_vscode.png)

### Etape 4 : Creation du Dockerfile

Le Dockerfile definit l'image Docker personnalisee basee sur Apache Airflow 2.9.3.

Creez un fichier `Dockerfile` a la racine du projet :

```dockerfile
FROM apache/airflow:2.9.3
USER root
RUN apt-get update && apt-get -y install git && apt-get clean
USER airflow
```

**Explication ligne par ligne :**

| Ligne | Description |
|-------|-------------|
| `FROM apache/airflow:2.9.3` | Utilise l'image officielle d'Airflow version 2.9.3 comme base |
| `USER root` | Passe en mode root pour installer des paquets systeme |
| `RUN apt-get update && ...` | Met a jour les paquets et installe Git |
| `USER airflow` | Revient a l'utilisateur airflow pour la securite |

![Dockerfile dans VS Code](screenshots/dockerfile_vscode.png)

### Etape 5 : Creation du fichier docker-compose.yml

Le fichier `docker-compose.yml` orchestre le demarrage des services.

Creez le fichier `docker-compose.yml` :

```yaml
version: '3'
services:
  sleek-airflow:
    image: sleek-airflow:latest
    build: .
    volumes:
      - ./airflow:/opt/airflow
      - ./dags:/opt/airflow/dags
    ports:
      - "8080:8080"
    command: airflow standalone
```

**Explication detaillee :**

| Parametre | Description |
|-----------|-------------|
| `version: '3'` | Version de la syntaxe Docker Compose |
| `image: sleek-airflow:latest` | Nom de l'image construite |
| `build: .` | Construit l'image a partir du Dockerfile dans le repertoire courant |
| `volumes` | Monte les dossiers locaux dans le conteneur |
| `./airflow:/opt/airflow` | Persiste les donnees Airflow (base de donnees, logs, etc.) |
| `./dags:/opt/airflow/dags` | Monte le dossier des DAGs pour le developpement |
| `ports: "8080:8080"` | Expose le port 8080 pour l'interface web |
| `command: airflow standalone` | Lance Airflow en mode standalone (webserver + scheduler + DB) |

![docker-compose.yml dans VS Code](screenshots/docker_compose_vscode.png)

### Etape 6 : Construction et lancement d'Airflow

#### 6.1 : Construction de l'image Docker

```bash
docker-compose build
```

Cette commande construit l'image `sleek-airflow` a partir du Dockerfile.

![Construction de l'image](screenshots/docker_compose_build.png)

#### 6.2 : Demarrage d'Airflow

```bash
docker-compose up -d
```

Le flag `-d` lance le conteneur en arriere-plan (mode detache).

![Demarrage d'Airflow](screenshots/docker_compose_up.png)

#### 6.3 : Verification du statut

```bash
docker-compose ps
```

Resultat attendu :
```
NAME                          COMMAND              SERVICE          STATUS
sleek-airflow-1    "airflow standalone"   sleek-airflow    running (healthy)
```

![Statut du conteneur](screenshots/docker_compose_ps.png)

#### 6.4 : Consultation des logs

Pour voir les logs et recuperer le mot de passe admin :

```bash
docker-compose logs
```

> **Important** : Le mot de passe admin est genere automatiquement lors du premier demarrage. Cherchez dans les logs une ligne comme :
> ```
> standalone | Login with username: admin  password: XXXXXXXXXX
> ```

![Logs avec mot de passe](screenshots/docker_logs_password.png)

### Etape 7 : Acces a l'interface Web d'Airflow

Ouvrez votre navigateur et accedez a : **http://localhost:8080**

- **Username** : `admin`
- **Password** : (recupere dans les logs a l'etape precedente)

![Page de connexion Airflow](screenshots/airflow_login.png)

#### Vue d'ensemble de l'interface Airflow

Apres connexion, vous accedez au tableau de bord principal :

```
+------------------------------------------------------------------+
|  AIRFLOW                                    [Admin] [Docs] [+]   |
+------------------------------------------------------------------+
|                                                                  |
|  DAGs                                                            |
|  +------------------------------------------------------------+  |
|  | Toggle | DAG Id        | Owner   | Runs | Schedule | Last   | |
|  |--------|---------------|---------|------|----------|--------| |
|  |  [ON]  | welcome_dag   | airflow |  5   | @daily   | Success| |
|  |  [ON]  | example_dag   | airflow |  3   | @hourly  | Running| |
|  +------------------------------------------------------------+  |
|                                                                  |
+------------------------------------------------------------------+
```

**Les differentes vues de l'interface :**

| Vue | Description |
|-----|-------------|
| **DAGs** | Liste de tous les DAGs avec leur statut |
| **Graph** | Visualisation graphique des dependances entre taches |
| **Tree** | Vue arborescente de l'historique des executions |
| **Calendar** | Calendrier des executions |
| **Gantt** | Diagramme de Gantt des durees d'execution |
| **Code** | Code source du DAG |

![Interface principale Airflow](screenshots/airflow_dashboard.png)

---

## Partie B : Creation d'un DAG

### Qu'est-ce qu'un DAG ?

Un **DAG** (Directed Acyclic Graph) est un graphe oriente sans cycle. Dans Airflow, il represente un workflow compose de taches avec des dependances.

```
Flux de notre DAG :

+----------------+     +----------------+     +---------------------+
|                |     |                |     |                     |
| print_welcome  +---->+  print_date    +---->+ print_random_quote  |
|                |     |                |     |                     |
+----------------+     +----------------+     +---------------------+
     Tache 1                Tache 2                  Tache 3
```

### Etape 1 : Creation du dossier dags

Creez un dossier `dags/` a la racine du projet :

```bash
mkdir dags
```

### Etape 2 : Creation du fichier welcome_dag.py

Creez le fichier `dags/welcome_dag.py` avec le contenu suivant :

```python
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime
import requests


def print_welcome():
    print("Bienvenue sur Airflow!")


def print_date():
    print("La date d'aujourd'hui est : ", datetime.today().strftime('%Y-%m-%d'))


def print_random_quote():
    response = requests.get("https://catfact.ninja/fact")
    random_quote = response.json()['fact']
    print("Voici un fait interessant : ", random_quote)


dag = DAG(
    'welcome_dag',
    default_args={'owner': 'airflow', 'start_date': days_ago(1)},
    description='Un DAG simple avec 3 taches',
    schedule_interval='@daily',
)

print_welcome_task = PythonOperator(
    task_id='print_welcome',
    python_callable=print_welcome,
    dag=dag,
)

print_date_task = PythonOperator(
    task_id='print_date',
    python_callable=print_date,
    dag=dag,
)

print_random_quote_task = PythonOperator(
    task_id='print_random_quote',
    python_callable=print_random_quote,
    dag=dag,
)

print_welcome_task >> print_date_task >> print_random_quote_task
```

![DAG dans VS Code](screenshots/dag_code_vscode.png)

### Etape 3 : Explication du code

#### 3.1 : Les imports

```python
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.utils.dates import days_ago
from datetime import datetime
import requests
```

| Import | Role |
|--------|------|
| `DAG` | Classe principale pour definir un DAG |
| `PythonOperator` | Operateur qui execute une fonction Python |
| `days_ago` | Utilitaire pour definir la date de debut |
| `datetime` | Module Python standard pour manipuler les dates |
| `requests` | Bibliotheque HTTP pour appeler des API externes |

#### 3.2 : Les fonctions des taches

**Tache 1 - print_welcome :**
```python
def print_welcome():
    print("Bienvenue sur Airflow!")
```
Affiche un simple message de bienvenue.

**Tache 2 - print_date :**
```python
def print_date():
    print("La date d'aujourd'hui est : ", datetime.today().strftime('%Y-%m-%d'))
```
Affiche la date du jour au format AAAA-MM-JJ.

**Tache 3 - print_random_quote :**
```python
def print_random_quote():
    response = requests.get("https://catfact.ninja/fact")
    random_quote = response.json()['fact']
    print("Voici un fait interessant : ", random_quote)
```
Appelle l'API Cat Facts et affiche un fait aleatoire sur les chats.

#### 3.3 : Definition du DAG

```python
dag = DAG(
    'welcome_dag',
    default_args={'owner': 'airflow', 'start_date': days_ago(1)},
    description='Un DAG simple avec 3 taches',
    schedule_interval='@daily',
)
```

| Parametre | Valeur | Description |
|-----------|--------|-------------|
| `dag_id` | `'welcome_dag'` | Identifiant unique du DAG |
| `owner` | `'airflow'` | Proprietaire du DAG |
| `start_date` | `days_ago(1)` | Le DAG peut s'executer depuis hier |
| `description` | `'Un DAG simple...'` | Description affichee dans l'interface |
| `schedule_interval` | `'@daily'` | Execution quotidienne |

**Intervalles de planification disponibles :**

| Preset | Signification | Equivalent Cron |
|--------|---------------|-----------------|
| `@once` | Une seule fois | - |
| `@hourly` | Chaque heure | `0 * * * *` |
| `@daily` | Chaque jour a minuit | `0 0 * * *` |
| `@weekly` | Chaque dimanche | `0 0 * * 0` |
| `@monthly` | Premier jour du mois | `0 0 1 * *` |
| `@yearly` | Premier jour de l'annee | `0 0 1 1 *` |

#### 3.4 : Creation des taches

```python
print_welcome_task = PythonOperator(
    task_id='print_welcome',
    python_callable=print_welcome,
    dag=dag,
)
```

Chaque tache est un `PythonOperator` qui :
- A un `task_id` unique dans le DAG
- Appelle une `python_callable` (fonction Python)
- Est rattachee au `dag`

#### 3.5 : Definition des dependances

```python
print_welcome_task >> print_date_task >> print_random_quote_task
```

L'operateur `>>` definit l'ordre d'execution :

```
print_welcome ---> print_date ---> print_random_quote
```

### Etape 4 : Verification du DAG dans l'interface

Apres avoir sauvegarde le fichier, le DAG apparait automatiquement dans l'interface Airflow (delai de quelques secondes).

#### 4.1 : Le DAG dans la liste

![DAG dans la liste](screenshots/dag_in_list.png)

#### 4.2 : Vue Graph du DAG

La vue Graph montre les dependances entre les taches :

```
+------------------------------------------------------------------+
|  DAG: welcome_dag                          [Graph] [Tree] [Code] |
+------------------------------------------------------------------+
|                                                                  |
|    [print_welcome] ----> [print_date] ----> [print_random_quote] |
|      (success)            (success)            (success)         |
|                                                                  |
+------------------------------------------------------------------+
```

![Vue Graph du DAG](screenshots/dag_graph_view.png)

#### 4.3 : Execution du DAG

Pour declencher manuellement le DAG :

1. Activez le DAG avec le toggle (bouton ON/OFF)
2. Cliquez sur le bouton "Play" (Trigger DAG)
3. Observez l'execution dans la vue Graph

![Execution du DAG](screenshots/dag_trigger.png)

#### 4.4 : Verification des logs d'une tache

Cliquez sur une tache puis sur "Log" pour voir sa sortie :

```
[2024-xx-xx] INFO - Bienvenue sur Airflow!
[2024-xx-xx] INFO - Marking task as SUCCESS
```

![Logs de la tache](screenshots/task_logs.png)

### Etape 5 : Test du DAG en ligne de commande

Vous pouvez aussi tester le DAG via la ligne de commande :

```bash
docker-compose exec sleek-airflow airflow dags test welcome_dag 2024-01-01
```

Pour tester une tache individuellement :

```bash
docker-compose exec sleek-airflow airflow tasks test welcome_dag print_welcome 2024-01-01
```

Resultat attendu :
```
[2024-01-01] INFO - Bienvenue sur Airflow!
[2024-01-01] INFO - Marking task as SUCCESS. dag_id=welcome_dag, task_id=print_welcome
```

![Test en ligne de commande](screenshots/dag_test_cli.png)

---

## Partie C : Arret d'Airflow

### Etape 1 : Arret des conteneurs

Pour arreter Airflow et tous les services :

```bash
docker-compose down
```

Resultat attendu :
```
[+] Running 2/2
 - Container sleek-airflow-1  Removed
 - Network airflow-avec-docker_default  Removed
```

![Arret d'Airflow](screenshots/docker_compose_down.png)

### Etape 2 : Verification de l'arret

```bash
docker-compose ps
```

Aucun conteneur ne devrait etre affiche.

### Etape 3 : Nettoyage (optionnel)

Pour supprimer l'image Docker construite :

```bash
docker rmi sleek-airflow:latest
```

Pour supprimer tous les volumes et donnees :

```bash
docker-compose down -v
```

> **Attention** : Cette commande supprime definitivement toutes les donnees d'Airflow (base de donnees, logs, historique).

---

## Conclusion

Dans ce TP, nous avons :

1. **Installe Apache Airflow** avec Docker en utilisant un Dockerfile personnalise et Docker Compose
2. **Cree un DAG** avec trois taches interconnectees :
   - Affichage d'un message de bienvenue
   - Affichage de la date du jour
   - Appel d'une API externe (Cat Facts)
3. **Explore l'interface web** d'Airflow pour visualiser et executer notre DAG
4. **Appris les concepts fondamentaux** : DAG, Operators, Tasks, Dependencies

### Recapitulatif de l'architecture du projet

```
+---------------------------------------------------------------+
|                    Machine Locale                              |
|                                                               |
|  +---------------------------+   +-----------------------+    |
|  |    VS Code (IDE)          |   |   Navigateur Web      |    |
|  |                           |   |   http://localhost:8080|    |
|  |  - Dockerfile             |   +-----------+-----------+    |
|  |  - docker-compose.yml     |               |               |
|  |  - dags/welcome_dag.py    |               |               |
|  +---------------------------+               |               |
|                                              |               |
|  +-------------------------------------------+------------+   |
|  |              Docker Desktop                            |   |
|  |                                                        |   |
|  |  +--------------------------------------------------+ |   |
|  |  |        Conteneur : sleek-airflow                  | |   |
|  |  |                                                    | |   |
|  |  |  +------------+ +----------+ +----------------+   | |   |
|  |  |  | Web Server | | Scheduler| |    Executor    |   | |   |
|  |  |  | (port 8080)| |          | |                |   | |   |
|  |  |  +------------+ +----------+ +----------------+   | |   |
|  |  |                                                    | |   |
|  |  |  +----------------------------------------------+ | |   |
|  |  |  |           SQLite Database                     | | |   |
|  |  |  +----------------------------------------------+ | |   |
|  |  |                                                    | |   |
|  |  |  Volume: ./dags --> /opt/airflow/dags              | |   |
|  |  +--------------------------------------------------+ |   |
|  +--------------------------------------------------------+   |
+---------------------------------------------------------------+
```

### Commandes utiles

| Commande | Description |
|----------|-------------|
| `docker-compose build` | Construire l'image Docker |
| `docker-compose up -d` | Demarrer Airflow en arriere-plan |
| `docker-compose down` | Arreter Airflow |
| `docker-compose logs` | Voir les logs |
| `docker-compose ps` | Voir le statut des conteneurs |
| `docker-compose exec sleek-airflow airflow dags list` | Lister les DAGs |
| `docker-compose exec sleek-airflow airflow tasks test <dag_id> <task_id> <date>` | Tester une tache |

---

> **Note** : Les captures d'ecran doivent etre ajoutees dans le dossier `screenshots/` et correspondent aux etapes decrites dans ce rapport. Remplacez les placeholders d'images par vos propres captures.
