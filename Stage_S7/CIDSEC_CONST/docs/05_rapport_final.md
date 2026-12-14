# 05 — Rapport technique final / Final technical report

> **Document contractuel de clôture** — Phase 5 du stage de fin d'études.
> Il rassemble l'architecture, les décisions techniques, les résultats mesurés, les
> limites et les perspectives du projet CIDSEC_CONST.
> *Closing deliverable — gathers architecture, technical decisions, measured results,
> limits and perspectives of the CIDSEC_CONST project.*

**Auteur** : Bertrand LEVODO — étudiant ingénieur CESI
**Tuteur** : CIDSEC Consulting (Luxembourg) · **Période** : 21/09/2026 → 12/02/2027
**Version** : 1.0 — 10/12/2026

---

## 1. Résumé exécutif / Executive summary

Le projet a consisté à concevoir et industrialiser une **plateforme data de bout en
bout**, depuis l'ingestion de données brutes multi-sources (e-commerce, marchés
financiers, IoT, API REST) jusqu'à la restitution décisionnelle (Power BI) et
prédictive (Machine Learning).

**Résultats clés / key results** :

| Domaine | Résultat mesuré |
|---|---|
| Pipeline Medallion | 6 sources · ~5 M lignes · 14 tables Bronze · 17 Silver · 19 Gold/PostgreSQL |
| Qualité des données | 41 contrôles automatisés · **0 échec** au dernier run |
| Prédiction des retards (XGBoost) | **AUC = 0,73** · facteurs : saisonnalité, météo, fret |
| Prévisions CA (Prophet) | 90 jours · **WAPE 36 %** (grandes catégories) |
| Prévisions IoT (Prophet) | 90 jours · **WAPE 1,6-3,8 %** (pays) · 4/4 baselines battues |
| BI | rapport Power BI 6 pages connecté à PostgreSQL |
| Orchestration | 5 DAGs Airflow · chaîne complète validée |

---

## 2. Contexte et objectifs / Context and objectives

**Sujet contractuel** : construire un pipeline de données complet (ingestion →
transformation → stockage → visualisation) intégrant des composants IA/ML, avec une
architecture **Medallion (Bronze/Silver/Gold)**, des outils open source (Apache suite),
du **Docker**, et **Power BI** pour la restitution.

**Objectifs opérationnels** :
1. Fiabiliser des données hétérogènes (22 anomalies métier identifiées à l'audit)
2. Industrialiser leur traitement (rejouable, orchestré, contrôlé)
3. En extraire de la valeur prédictive (retards, ventes, énergie)
4. Rendre le tout lisible par les métiers (tableau de bord)

---

## 3. Architecture réalisée / Implemented architecture

```
Sources (Données/)                    Orchestration            Restitution
┌─────────────────────┐            ┌──────────────┐        ┌───────────────┐
│ E-commerce (9 CSV)  │            │   Airflow    │        │   Power BI    │
│ Cymbal (1,2 M)      │──spark───▶ │  5 DAGs      │        │  6 pages      │
│ UCI + OPSD (IoT)    │  jobs      │  planifiés   │        │  (CIDSEC.pbix)│
│ API météo + FX      │            └──────┬───────┘        └───────▲───────┘
└─────────────────────┘                   │                        │
        │                                 ▼                        │ JDBC
        ▼                          ┌──────────────┐         ┌──────┴───────┐
   ┌─────────┐   ┌─────────┐      │ Qualité (DQ) │         │ PostgreSQL   │
   │  HDFS   │◀──│  Hive   │      │ 41 contrôles │         │ gold_db      │
   └─────────┘   └─────────┘      └──────────────┘         └──────────────┘
   Bronze(14)    Silver(17) ────▶ Gold (étoile : 6 dims, 4 faits) + ML (7 tables)
```

**Couches / layers** :
- **Bronze** : copies brutes datées (Parquet partitionné), typage minimal
- **Silver** : données nettoyées (règles A1-A14 e-commerce, B1-B8 IoT/API),
  jeux enrichis multi-sources (`conformed_*` : commandes ⋈ météo, trades ⋈ FX)
- **Gold** : schéma en étoile + KPI + tables ML, exporté en PostgreSQL par Spark JDBC

---

## 3 bis. Schéma en étoile détaillé — 4 faits × 6 dimensions / Detailed star schema

> **Lecture du schéma / how to read** : chaque **table de fait** (rectangle plein) porte
> les **mesures** (montants, puissances…) ; chaque **dimension** (ellipse) porte les
> **descripteurs** (qui, quand, où, quoi). Les flèches = les jointures par clé.

```
                              ┌──────────────────────┐
               ┌──────────────│   dim_date           │◄──────────────┐
               │              │ clé : jour           │               │
               │              │ annee, mois, semaine │               │
               │              │ jour_semaine, weekend│               │
               │              └──────────▲───────────┘               │
               │                         │                           │
   jour_achat  │                         │ jour                      │ jour
               │                         │                           │
┌──────────────┴─────────┐   ┌──────────┴───────────┐   ┌──────────┴──────────┐
│   fact_commande        │   │  fact_trades         │   │ fact_foyer_jour     │
│ 99 441 commandes       │   │ 1 222 553 transactions│  │ 1 foyer × 4 ans     │
│ montants, délais,      │   │ symboles, quantités, │   │ puissances,         │
│ is_late, review_score  │   │ valeurs usd/eur/brl  │   │ sous-compteurs kWh  │
└──────────▲─────────────┘   └──────────────────────┘   └─────────────────────┘
           │ customer_id
┌──────────┴─────────────┐                  ┌──────────────────────┐
│   dim_client           │                  │  dim_pays            │
│ 99 441 clients         │                  │  clé : pays          │
│ ville, état, zip       │                  │  nom_pays            │
└────────────────────────┘                  └──────────▲───────────┘
                                                       │ pays
                                          ┌────────────┴───────────┐
                                          │ fact_energie_jour      │
                                          │ 5 pays × ~2 100 jours  │
                                          │ charge MW, prix,       │
                                          │ solaire, éolien        │
                                          └────────────────────────┘

  Dimensions complémentaires (univers e-commerce, explorables via les tables Silver) :
  ┌───────────────┐  ┌───────────────┐  ┌────────────────────┐
  │ dim_produit   │  │ dim_vendeur   │  │ dim_geographie     │
  │ product_id    │  │ seller_id     │  │ zip_code_prefix    │
  │ catégorie,    │  │ ville, état   │  │ lat/lng, ville,    │
  │ dimensions…   │  │               │  │ état               │
  └───────────────┘  └───────────────┘  └────────────────────┘
```

### Tableau des jointures / join map

| Fait | Dimension | Clé de jointure | Cardinalité | Usage |
|---|---|---|---|---|
| `fact_commande` | `dim_date` | `jour_achat = jour` | N:1 | analyse CA par période |
| `fact_commande` | `dim_client` | `customer_id` | N:1 | profils clients, géographie |
| `fact_trades` | `dim_date` | `trade_date = jour` | N:1 | volumes de marché par période |
| `fact_energie_jour` | `dim_date` | `jour` | N:1 | consommation dans le temps |
| `fact_energie_jour` | `dim_pays` | `pays` | N:1 | comparaison des pays |
| `fact_foyer_jour` | `dim_date` | `jour` | N:1 | consommation du foyer |

### Points de lecture / reading notes

1. **`dim_date` est la dimension pivot** : les **4 tables de faits** s'y rattachent —
   elle permet de filtrer toute l'analyse par période (année, trimestre, weekend…).
   *The date dimension is the pivot: all 4 fact tables join to it.*
2. **Chaque fait couvre un univers métier** : ventes (`fact_commande`), marchés
   (`fact_trades`), énergie nationale (`fact_energie_jour`), foyer connecté
   (`fact_foyer_jour`) — ils ne se joignent pas entre eux (unités différentes) mais se
   **comparent par la date**.
3. **`dim_produit`, `dim_vendeur`, `dim_geographie`** décrivent l'univers e-commerce ;
   `fact_commande` étant au **grain commande**, leur exploitation détaillée passe par les
   tables Silver (ex. : le CA par catégorie vient de `ml_forecast_ca`, construit sur le
   grain item ⋈ produit).
4. **Multi-devises** : `fact_trades` porte ses conversions en colonnes (`valeur_usd`,
   `valeur_eur`, `valeur_brl`) obtenues par jointure avec les taux FX — pas de dimension
   devise (choix de simplicité documenté).

---

## 4. Données / Data

| Source | Volume | Usage |
|---|---|---|
| Olist (Kaggle, e-commerce BR) | 1 350 445 lignes, 9 CSV | commandes, clients, produits, avis |
| Cymbal Investments (trades) | 1 222 562 lignes | transactions de marché |
| UCI Household Power | 2 075 259 lignes (télémétrie minute) | consommation électrique foyer |
| OPSD (énergie EU) | 50 401 heures × pays | charges électriques nationales |
| Open-Meteo (API) | 792 jours | contexte météo São Paulo |
| Frankfurter (API) | 136 jours ouvrés | taux de change USD |

**Audit initial** (`docs/01`) : 22 anomalies recensées (doublons d'avis, scores hors
bornes, coordonnées hors Brésil, trous temporels IoT, formats de dates hétérogènes…),
chacune associée à une **règle de correction traçable** (A1-A14, B1-B8).

---

## 5. Pipeline et qualité / Pipeline and quality

- **Ingestion** : `bronze_ingest.py` (CSV → Parquet daté), API REST archivées en JSON
- **Transformation** : 4 jobs Silver (21 règles), 1 job de jeux enrichis, 1 job Gold
- **Orchestration** : 5 DAGs Airflow (Bronze ⏸, Silver, Gold, Qualité, ML hebdomadaire)
- **Qualité** : `checks.py` — 6 familles de contrôles (unicité, complétude, validité,
  intégrité, fraîcheur, cohérence), persistés dans `dq.dq_checks`, alimentant la page
  « Monitoring qualité » de Power BI

**Point de méthode** : chaque action du projet est documentée **Pourquoi → Comment →
Vérification → équivalent à la main**, en **français et anglais**, pour être reproductible
par un membre débutant de l'équipe.

---

## 6. Machine Learning / results

| Modèle | Algorithme | Métrique | Résultat | Lecture métier |
|---|---|---|---|---|
| Retards de livraison | XGBoost (classification) | AUC | **0,73** | 2 retards sur 3 anticipés ; facteurs : saisonnalité (27 %), météo, fret |
| CA par catégories | Prophet (séries temporelles) | WAPE | **36 %** | bat la baseline saisonnière de 20-30 % sur les grandes catégories |
| Consommation électrique | Prophet | WAPE | **1,6-3,8 %** (pays) | 4/4 séries battent leur baseline ; demande électrique très prévisible |

**Méthodologie appliquée** : découpe train/test (30 j), comparaison à **2 baselines**
(veille, saison), métrique **WAPE** de référence (robuste aux jours à faible volume),
**Green Book** des colonnes (exclusions anti-fuites : dates de livraison, notes clients ;
anti-colinéarité : montant total, température moyenne), ré-entraînement hebdomadaire
automatisé (`dag_07_ml_train`) avec contrôle de fumée.

---

## 7. Décisions techniques et leçons / Technical decisions and lessons

| Décision | Pourquoi |
|---|---|
| La Silver ne consomme que le **dernier snapshot** Bronze | mélanger les snapshots (dont écritures interrompues) faisait s'effondrer les déduplications — bug racine du 18/11 |
| `max_active_runs=1` sur les DAGs | deux runs simultanés × 3 tâches dépassent la limite du scheduler (SIGTERM) |
| Métrique **WAPE** plutôt que MAPE | le MAPE explose sur les jours à CA quasi nul (1 204 % observés) |
| Connexion Power BI via **ODBC/DSN** | le connecteur natif exige SSL ; le DSN pilote le paramètre |
| Port Airflow **8280** | 8080 occupé par un logiciel local de la machine |
| Modèles ML via **`python`** (pas spark-submit) | commande identique à la validation manuelle = moindre risque |

---

## 8. Résultats de référence / Reference results

| Comptage | Valeur |
|---|---|
| `gold.fact_commande` | 99 441 |
| `gold.fact_trades` | 1 222 553 |
| `gold.kpi_ca_quotidien` | 634 jours |
| CA total | 15 843 553 R$ |
| Prévisions CA 90 j (TOTAL) | 1 994 731 R$ |
| Contrôles qualité (dernier run) | 41 / 41 ✅ |

*(sauvegarde complète : `sauvegardes/` — dump PostgreSQL 298 Mo + comptages)*

---

## 9. Limites et perspectives / Limits and perspectives

**Limites assumées** :
- Les données sont **historiques et figées** (pas de flux temps réel) — l'architecture
  est prête pour un rafraîchissement quotidien mais n'a pas été éprouvée sur flux continu
- Les petites séries de CA (relogios, esporte_lazer) sont trop irrégulières pour être
  prédictibles avec fiabilité (documenté, séries livrées à titre indicatif)
- L'environnement de développement (Docker Desktop sur Windows) a souffert d'instabilité
  (WSL) — contournée par des redémarrages documentés

**Perspectives** :
1. **Temps réel** : brancher Kafka sur l'ingestion (le modèle Medallion s'y prête)
2. **ML étendu** : détection d'anomalies sur les trades (isolation forest), features
   clientes (RFM) pour le scoring
3. **Cloud** : migration des conteneurs vers un cluster managé (Kubernetes)
4. **Self-service BI** : formation des métiers, Data Catalog

---

## 10. Annexes / Appendices

| Document | Contenu |
|---|---|
| `docs/01_rapport_audit_donnees.md` | audit détaillé des 6 sources (22 anomalies) |
| `docs/02_architecture_cible.md` | architecture cible |
| `docs/03_plan_projet.md` | plan + journal de réalisation |
| `docs/04_guide_installation.md` | installation de la plateforme |
| `docs/06_phase3_ml.md` | dossier ML détaillé (résultats, Green Book) |
| `docs/07_powerbi_guide.md` | construction manuelle du rapport Power BI |
| `sauvegardes/` | dump PostgreSQL + comptages de référence |
| `github.com/Levodo/CESI` | code complet commenté FR/EN |
