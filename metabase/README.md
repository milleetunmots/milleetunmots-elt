# Les dashboards Metabase, versionnés

Le dashboard n'est pas l'objet de référence : **la spec l'est**. Un YAML dans
`metabase/dashboards/` décrit le dashboard, `admin/metabase/apply_dashboard.py`
le construit. Un dashboard retouché à la main dans l'interface sera écrasé au
prochain apply — c'est voulu, c'est ce qui rend la spec faisante foi.

Repris du même dispositif dans `happypal-elt`
(`scripts/metabase/apply_dashboard.py`), en nettement plus simple : ce projet n'a
ni couche de métriques Metabase ni manifest dbt à valider. Les cartes sont en
SQL natif, ou en MBQL (voir « Une carte peut être en MBQL »).

## Utilisation

```bash
# valider la spec sans contacter Metabase
python admin/metabase/apply_dashboard.py metabase/dashboards/accompagnantes.yml --offline

# voir ce qui serait créé ou mis à jour — affiche un hash de plan
python admin/metabase/apply_dashboard.py metabase/dashboards/accompagnantes.yml

# appliquer le plan qu'on vient de lire
python admin/metabase/apply_dashboard.py metabase/dashboards/accompagnantes.yml --apply --confirm <hash>
```

Le hash sert à deux choses : on ne peut pas appliquer un plan qu'on n'a pas lu,
et si la spec ou Metabase ont bougé entre le plan et l'apply, le hash ne
correspond plus et l'apply refuse. Il couvre le **contenu** de chaque carte —
SQL, description, visualisation, position — et pas seulement les noms : sans
quoi retoucher une description laisserait un plan lu la veille applicable à une
spec qui a changé depuis.

## Un dossier par dashboard

Chaque dashboard vit dans **son propre dossier** sous « Claude » :
`collection: Claude/Accompagnantes`. Le sous-dossier est créé s'il manque, et
les cartes y sont rangées avec le dashboard — on voit d'un coup d'œil ce qui lui
appartient, et on peut le partager ou l'archiver d'un bloc sans trier.

Conséquence à connaître : l'outil reconnaît une carte **par son nom dans le
dossier cible**. Déplacer un dashboard d'un dossier à l'autre sans déplacer ses
cartes ferait recréer les cartes à côté des anciennes, au lieu de les mettre à
jour. Déplacer l'ensemble d'abord, appliquer ensuite.

## Le garde-fou

Le script **refuse tout chemin dont la racine n'est pas « Claude »**. La clé
d'API a le droit d'écrire dans six autres collections, et rien côté Metabase
n'empêche d'écraser le travail d'une autre équipe : cette vérification est la
seule barrière, elle est donc dans le code et pas seulement dans une consigne.

## Authentification

`~/.config/metabase/1001mots.env`, chmod 600, hors du dépôt :

```
MB_API_KEY=...
MB_URL=https://metabase.1001mots.org
```

Clé créée dans Metabase (Administration → Authentification → Clés d'API),
utilisateur `dashboard-claude`, non-admin. Elle se révoque d'un clic sans effet
de bord sur les dashboards existants.

## Écrire une spec

Voir `accompagnantes.yml`, qui sert de modèle. Les points qui ne se devinent
pas :

**Les filtres catégoriels sont des *field filters*.** Metabase va chercher les
valeurs en direct dans la colonne — aucune liste en dur à maintenir, aucune
valeur qui périme. En contrepartie, trois contraintes :

- la table doit être **synchronisée dans le modèle de données Metabase**, sans
  quoi le champ n'a pas d'identifiant et l'outil s'arrête. Lire un schéma en SQL
  natif ne suffit pas : `ANALYTICS` était interrogeable plusieurs heures avant
  d'être filtrable. La synchro passe seule chaque jour à 08:00 UTC ; pour ne
  pas attendre, un administrateur la lance depuis l'interface (Admin → Bases
  de données → snowflake_dw → « Synchroniser le schéma »). La clé d'API du
  script n'en a pas le droit : `POST /api/database/3/sync_schema` lui renvoie
  un 403 ;

- la table filtrée doit être **non aliasée** dans le SQL de la carte, sinon la
  clause générée ne résout pas ;
- le tag s'écrit `[[and {{slug}}]]`, **jamais `{{slug}}` nu**. Le tag rend une
  clause sans `and` devant, et `1=1` quand aucune valeur n'est choisie : écrit
  nu après un `where`, il produit `where ... 1=1` et la carte tombe en erreur de
  syntaxe. C'est l'erreur qui a coûté un aller-retour la première fois.

**Un paramètre numérique se déclare sans `dimension`.** C'est alors une
variable que Metabase recopie dans le SQL à la place de `{{slug}}` (écrit nu,
cette fois), obligatoire et avec une valeur par défaut :

```yaml
filters:
  - slug: mois
    display_name: Nombre de mois
    type: number/=
    default: 12
```

```sql
where fin >= dateadd(month, -{{mois}}, current_date)
```

Les cartes qui le lisent le listent dans `filters:` comme un filtre ordinaire.
Metabase n'affiche le champ que sur les onglets où une carte le lit. Un
`generator(rowcount => ...)` Snowflake exige une constante : générer large et
borner par `where seq <= {{mois}}`. Voir l'onglet 2 de `accompagnantes_v2.yml`.

**Une date se déclare aussi sans `dimension`, en `type: date/single`.** C'est
une variable **facultative et sans défaut** : un défaut fixe périmerait. La
carte l'écrit dans une section optionnelle et retombe sur sa propre date
relative quand le champ est vide :

```sql
coalesce([[{{date_1}}, ]] null, dateadd(month, -1, current_date))
```

Le `null` du milieu n'est pas décoratif : Snowflake refuse un `coalesce` à un
seul argument. Afficher quelque part les dates effectivement retenues (une
tuile suffit), le lecteur ne voit sinon qu’un champ vide. Voir
l’onglet « Comparer deux dates » de `sources_a_relancer.yml`.

**Une période se déclare en field filter de date**, sur une colonne date :
`type: date/all-options` avec une `dimension`. Le lecteur a alors tout le
sélecteur de Metabase (dates fixes, relatives, mois…), et le tag s'écrit comme
pour un filtre catégoriel, `[[and {{periode}}]]`. Une carte qui a sa propre
fenêtre glissante la remplace par la période choisie en posant le tag une
seconde fois : `(jours_depuis_envoi between 1 and 90 [[or {{periode}}]])`. Vide,
la fenêtre s'applique ; remplie, la période seule. Voir `rcs_v2.yml`.

**Un filtre peut porter sur des cartes qui lisent des tables différentes.** Sa
`dimension` vaut par défaut pour toutes les cartes ; une carte qui lit une
autre table la surcharge :

```yaml
    filters: [financeur, source]
    dimensions:
      source: ANALYTICS.INSCRIPTIONS_SOURCES_MOIS.SOURCE
```

Sans cette surcharge, un filtre ne touche que les cartes de sa table, et le
lecteur croit filtrer un dashboard qui ne l'est qu'à moitié — c'est arrivé sur
`sources_a_relancer.yml`. Une colonne ajoutée à une vue déjà synchronisée doit
l'être à son tour (« Colonne … absente »).

**Comparer « moi » à « la moyenne collective » demande deux lectures de la
table.** Le filtre s'injecte là où le tag est posé : s'il n'y a qu'une lecture,
il écrase aussi la moyenne, qui vaut alors toujours la valeur individuelle. La
spec `accompagnantes.yml` fait donc deux CTE — une filtrée, une non filtrée.

**Une carte peut être en MBQL** (`mbql:` au lieu de `sql:`), et doit l'être si
elle est destinée à un dashboard construit dans l'interface, comme le 86 : ses
filtres s'y branchent alors colonne pour colonne, comme sur ses autres cartes.
Tables et colonnes s'écrivent par leur nom, jamais par leur identifiant :
`source-table: FACT.MECENE`, `[champ, FACT.MECENE.FAMILY_ID]`, et pour une
colonne jointe `[champ, FACT.FAMILY_LANGUAGES.IS_FRENCH, Langues]` (alias de la
jointure) ; la table d'une jointure s'écrit `[table, FACT.FAMILY_LANGUAGES]`. Le
filtre d'une carte MBQL vise directement sa colonne, sans template-tag. Une
colonne dbt nouvelle n'est utilisable qu'après la synchro Metabase. Voir
`langues_familles.yml`.

**Les onglets** se déclarent dans `tabs:`, et chaque carte dit dans quel onglet
elle vit avec `tab:`. La grille fait 24 colonnes de large. Un dashboard sans
onglets omet simplement `tabs:` et `tab:` — voir `fidelity.yml`.

**Les cartes `heading` et `text`** ne sont pas des questions : elles portent un
`text:` au lieu d'un `sql:`, vivent dans le dashboard seul et n'apparaissent
jamais dans la collection. C'est là qu'on met les mises en garde de lecture,
pour qu'elles voyagent avec le dashboard et pas seulement dans une conversation.

**Un taux ne s'additionne jamais, et Metabase l'additionne pourtant.** Si deux
lignes du résultat partagent la même valeur de dimension, Metabase **somme** les
séries — un graphique de pourcentages a affiché 154 % parce que deux cohortes
démarrent le 24 mars 2025. Agréger dans le SQL à la maille exacte de la
dimension tracée, en ratio de sommes : `sum(numérateur) / sum(dénominateur)`,
jamais une moyenne de taux. C'est pourquoi `analytics.kpi_fidelity_cohorte`
expose ses numérateurs bruts à côté de ses taux.

**Vérifier qu'aucune série déclarée ne manque du résultat.** `graph.metrics`
nomme les colonnes à tracer : renommer un alias SQL sans renommer la série fait
disparaître la courbe, sans erreur ni message. Le contrôle tient en deux lignes
— comparer `graph.metrics` aux colonnes rendues — et il a déjà attrapé le cas.

**Une carte retirée de la spec n'est pas supprimée** : elle sort du dashboard
mais reste dans le dossier, orpheline. L'archiver à la main
(`PUT /api/card/<id>` avec `archived: true`) — l'outil ne le fait pas, pour ne
jamais détruire sur la foi d'une spec.

**Tester le SQL avant d'appliquer.** Une carte qui échoue en production est une
carte de trop ; le script ne valide pas le SQL pour vous. Les requêtes se
rejouent sur Snowflake via `admin/sf_conn.py`, en remplaçant le tag par la
clause que Metabase générerait.

## Les dashboards existants

| Spec | Dossier | Dashboard | Pour qui |
|---|---|---|---|
| `accompagnantes.yml` | `Claude/Accompagnantes` | [119](https://metabase.1001mots.org/dashboard/119) | Les accompagnantes : le programme, et chacune face au collectif |
| `accompagnantes_v2.yml` | `Claude/Accompagnantes v2` | [123](https://metabase.1001mots.org/dashboard/123) | Deuxième version, à côté du 119 : un panaché du dashboard Mécènes sur douze mois, et les leviers sous chaque métrique individuelle |
| `accompagnantes_v3.yml` | `Claude/Accompagnantes v3` | [126](https://metabase.1001mots.org/dashboard/126) | Version allégée de la v2 : sans villes ni livres par mois, couleurs par bloc ; onglet 2 réduit à mes appels, joindre (taux OK, rendez-vous) et la petite mission, recommandations regroupées |
| `fidelity.yml` | `Claude/Suivi Fidelity` | [118](https://metabase.1001mots.org/dashboard/118) | Suivi des engagements du contrat Fidelity |
| `suivi_projet.yml` | `Claude/Suivi de projet` | [120](https://metabase.1001mots.org/dashboard/120) | Où en est chaque financeur de ce qu'il a contractualisé |
| `suivi_projet_v2.yml` | `Claude/Suivi de projet v2` | [124](https://metabase.1001mots.org/dashboard/124) | Le même après les retours du métier : enfants inscrits face à l'engagement partenaire, financeurs et règles du métier. Remplacera le 120 |
| `sources_a_relancer.yml` | `Claude/Sources a relancer` | [122](https://metabase.1001mots.org/dashboard/122) | Les sources d'inscription inactives ou en baisse, et à qui écrire |
| `rcs.yml` | `Claude/RCS` | [125](https://metabase.1001mots.org/dashboard/125) | Le RCS dans le programme : déploiement, réception, clics et réponses, et ce qui a bougé — ou pas — côté appels |
| `rcs_v2.yml` | `Claude/RCS v2` | [129](https://metabase.1001mots.org/dashboard/129) | L'essentiel en une page (envois, réception, conversion face au SMS), un onglet SMS contre RCS à périmètre égal (façon test A/B), puis cinq onglets exhaustifs aux cartes numérotées, en attente de tri |
| `qualite_appels.yml` | `Claude/Qualite des appels` | [127](https://metabase.1001mots.org/dashboard/127) | La coordinatrice : les appels à améliorer, les excellents et ceux mis à part, d'après la grille qualité. Remplace l'onglet V2 du 111, fait à la main et laissé intact |
| `questionnaires_parents.yml` | `Claude/Questionnaires parents` | [128](https://metabase.1001mots.org/dashboard/128) | Part des familles qui répondent au questionnaire initial et à celui de mi-parcours, par département : combien de parents répondraient à des questions de pratiques parentales |
| `langues_familles.yml` | `Claude/Langues des familles` | [131](https://metabase.1001mots.org/dashboard/131) | Nombre de langues parlées à la maison et langues les plus parlées, à poser sur le dashboard Mécènes (86) avec ses filtres famille / source |

Les deux sont en spec : un renommage de colonne dans dbt se rattrape maintenant
en relançant l'apply, au lieu de casser une carte sans prévenir — ce qui était
déjà arrivé une fois au 118.
