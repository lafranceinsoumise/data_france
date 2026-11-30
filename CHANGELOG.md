data_france
===========

Version 1.2.0
-------------

- ajout des communes de Saint-Pierre-et-Miquelon, Saint-Barthélemy et Saint-Martin, sans département, avec leurs géométries (livraisons ADMIN-EXPRESS-COG de l'IGN propres à chaque collectivité), populations et codes postaux ; pour revenir avant la migration `0039`, supprimer d'abord les élus municipaux de ces communes (codes 975xx, 977xx et 978xx), puis les communes elles-mêmes, ainsi que toute référence à ces communes dans l'application qui utilise data_france
- corrige l'orthographe de Saint-Barthélemy

Version 1.1.0
-------------

- ajout des sénateurs (modèle `Senateur`), à partir de l'open data du Sénat

Version 1.0.2
-------------

- corrige l'index de recherche des communes, dont la moitié n'était plus trouvable
- mise à jour des données du COG 2026

Version 1.0.1
-------------

- mise à jour des sources (septembre 2026)
- élargit les versions acceptées de django-countries (jusqu'à la 9) et setuptools
- ajout d'un environnement de développement Lando et de sa documentation

Version 1.0.0
-------------

- passage à Django 5 (Django 4 n'est plus supporté) et Python 3.11 minimum
- remplace `GeoModelAdmin` et `OSMGeoAdmin`, supprimés dans Django 5, par `GISModelAdmin` dans l'admin
- mise à jour des données de mandats (députés, élus municipaux, départementaux et régionaux)

Version 0.15.0
--------------

- mise à jour des sources
- correction des codes EPCI
- correction des colonnes d'horaire pour les mairies
- ajout de codes départementaux manquants pour les élus
- ajout de documentation pour build et publier le projet
- mise à jour de psycopg vers la version 3


Version 0.14.7
--------------

- importe effectivement les liens entre circonscriptions consulaires et législatives

Version 0.14.6
--------------

- Mise à jour du COG
- meilleure gestion des collectivités locales de niveau départemental et régional
- ajoute la section départementale d'élection aux élus régionaux
- ajoute la circonscription législative correspondant à une circonscription consulaire

Version 0.14.5
--------------

Fix d'un bug sur la méthode `__str__` des élus municipaux.

Version 0.14.4
--------------

Ajout d'un champ « actif » aux modèles d'élus pour indiquer si les
mandats sont en cours ou dans le passé.

Version 0.14.3
--------------

Retour à psycopg2 en attendant que la version 3 soit supportée par
Django.

Version 0.14.2
--------------

* Mise à jour du Répertoire National des Élus (décembre 2022)
* Ajout du référendum de 2005 et des élections 2012 et 2022
* Ajout de la 16ème législature pour les députés

Version 0.14.1
--------------

* Ajout des pays associés à chaque consulat
* Mises à jour de plusieurs sources

Version 0.14.0
--------------

* Ne pas bloquer la version de django à 3.1

Version 0.13.6
--------------

* La fonction correcte est exportée pour les maires déléguées qui sont aussi
  maires adjoints.

Version 0.13.5
--------------

* Mise à jour du RNE à décembre 2021
* Ajout des géométries des cantons
* Ajout de la nomenclature des catégories socio-professionnelles

Version 0.13.4
--------------

* Ajouts d'index de recherche à toutes les catégories d'élus

Version 0.13.3
--------------

* Correction d'un bug d'affichage des élus régionaux

Version 0.13.2
-----------

* Ajout des conseiller·ères régionaux·ales
* Ajout des député·es européen·nes

Les conseillers régionaux sont pour le moment reliés directement aux régions plutôt qu'aux
collectivités régionales, mais c'est une mesure temporaire, par simplicité.

Version 0.13.1
--------------

* Ajout des conseillers départementaux
* Ajout de l'administration pour les cantons

Version 0.13.0
--------------

* Documentation légèrement enrichie (on y est pas encore)
* Retravail complet de la liste des collectivités à rôle départemental pour les
  inclure toutes, même celle qui étaient inclues ailleurs, avec les codes
  utilisés par l'INSEE.

Version 0.12.2
--------------

* Ajout de l'admin pour les circonscriptions législatives

Version 0.12.1
--------------

Nouvelles fonctionnalités
* Ajout des circonscriptions législatives et des députés
* Les populations sont recalculées pour les communes modifiées (fusions et
  rétablissements) après 2019

Mises à jour :
* Mise à jour du COG et d'admin-express à la version de 2021

Résolutions de bugs:
* Les mairies Corses n'étaient pas importées

**Attention** : la version 0.12.0 a été publiée incorrectement avec une dépendance inutile.

Version 0.11.5
--------------

* Ajout des circonscriptions consulaires

Version 0.11.4
--------------

* Mise à jour du RNE avec la version d'avril 2021

Version 0.11.3
--------------

* Mise à jour des codes postaux

Version 0.11.2
--------------

* Ajout de l'information des parrainages 2017 aux élus municipaux
* Passage à *poetry* pour la gestion des dépendances et le paquetage
* Les fichiers sources bruts sont maintenant sauvegardées dans le dépôt git avec le code.
  Cela permet de reconstruire le paquet sans rien télécharger.
* Ajout de la normalisation sur la recherche par texte

**Attention** : la version 0.11.1 a été incorrectement publiée.

Version 0.11.0
--------------

* Mise à jour des EPCI pour la liste 2020
* Ajout des mandats EPCI aux élus municipaux
* Conseils municipaux et d'EPCI affichés sur les pages respectives
* Gestion de l'ordre des adjoints

**Attention** : les version 0.10.9 et 0.10.10 ont été incorrectement publiées et ne sont pas fonctionnelles.

Version 0.10.8
--------------

* Ajout des informations liées aux mairies pour chaque commune
* Correction d'un bug sur la vue `DepartementParCodeView`

Version 0.10.7
--------------

* Les noms des collectivités de niveau départemental ne comportent plus la partie "Conseil département de",
  mais reprennent juste le nom du département ; pour Lyon, le nom est "Métropole de Lyon"
* Idem pour les régions, avec comme exceptions les assemblées uniques ou le nom entier est repris (par exemple
  "Assemblée de Corse")
* Les attributs `nom_complet` (avec l'article) et `nom_avec_charniere` sont maintenant présents sur tous
  les modèles.

Version 0.10.6
--------------

* Interprétation correcte des dates saisies dans un format non standard dans le
  répertoire national des élus (par exemple 03/07/20 au lieu de 03/07/2020)
* Correction d'un bug dans le backend, sans aucune conséquence sur les versions
  publiées

Version 0.10.5
--------------

* Ajout de la recherche plein texte sur les élus municipaux

Version 0.10.4
--------------

* Mise à jour du référentiel COG vers la version de décembre 2020.
* Ajout de l'ensemble des élus municipaux depuis le Répertoire National des Élus

Version 0.10.3
--------------

* Remplacement de la mention obsolète de « conseil général » par « conseil départemental »
* Mise à jour des codes postaux

Version 0.10.2
--------------

* Version corrective de la précédente, avec les données.

Version 0.10.1
--------------

* Compatibilité Django 3
* Ajout de la liste des cantons (sans géométrie pour le moment)

Ne pas utiliser : version publié par accident sans les fichiers de données.

Version 0.10.0
--------------

Breaking changes :
* Les URLs par défaut des vues ont changé

Autres changements :
* Ajout de vues d'affichage 

Version 0.9.2
-------------

* Rajoute des vues JSON de récupération pour les régions et départements
* Les trois vues JSON ont un mode GeoJSON pour récupérer les géométries.

Version 0.9.1
-------------

* Rajoute `__str__` aux collectivités départementales et régionales.
* Rajoute le champ de recherche à l'admin des régions et départements

Version 0.9.0
-------------

* Ajoute collectivités départementales, y compris la métropole de Lyon
* Ajoute collectivités régionales, y compris les collectivités territoriales uniques comme la Corse ou la Martinique
* Nettoyage de l'admin

Version 0.8.3
-------------

* Ajout des codes postaux
* Import un peu plus rapide (en segmentant en plusieurs transactions)

Version 0.8.2
-------------

* Régle le bug de plantage de la vue de recherche de commune lorsque celle-ci
  renvoyait une commune déléguée ou associée comme un des résultats.
* Les régions sont maintenant ordonnées par défaut dans l'ordre alphabétique.

Version 0.8.1
-------------

* Corrige la vue d'admin des communes

Version 0.8.0
-------------

Principaux changements :

* `data_france` n'est maintenant explicitement compatible qu'avec PostGIS
* Ajout des régions et des départements
* Les données ne sont plus importées dans le cadre d'une migration, cela prenait
  trop de temps à chaque création de la base de test et ralentissait donc les 
  tests de toute application Django qui intégrerait ce paquet. À la place, une
  commande de management `update_data_france` a été ajoutée.

Autres changements :

* Ajoute un module `urls.py` avec un chemin vers défaut vers la vue de recherche
* La mise à jour des données a été grandement accéléré en utilisant la commande
  `COPY` pour importer les données dans une table temporaire, puis une insertion
  utilisant l'option `ON COMMIT`. Ces deux fonctionnalités sont spécifiques à
  PostgreSQL.
* Les `id` des différentes entités géographiques sont maintenant assurées de rester
  stable à l'avenir.
