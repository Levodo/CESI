# Aide-mémoire — démonstration en direct (5 minutes) / Live demo cheat-sheet

> **Rôle de ce document** : le « script » de la démonstration qui suit les slides.
> À garder ouvert (ou imprimé) pendant la soutenance. Chaque minute indique quoi
> montrer, quoi dire, et quoi vérifier.
> *The 'script' of the live demo after the slides. Keep it open during the defense.*

**Avant de commencer (checklist, 2 min avant)** :
- [ ] Docker Desktop lancé + conteneurs `cidsec-*` actifs (`docker ps`)
- [ ] Power BI ouvert sur `CIDSEC_project.pbix` (page « Synthèse »)
- [ ] Navigateur ouvert : `http://localhost:8280` (Airflow, admin/admin)
- [ ] Onglet VSCode prêt sur `spark_jobs/silver_olist.py`

---

## Minute 0-1 — Le fil rouge : de la donnée brute à la décision

**Montrer** : la page « Synthèse » de Power BI.
**Dire** : *« Tout ce que vous voyez est produit par le pipeline depuis 6 fichiers bruts :
CA de 15,84 millions, 99 441 commandes, 8 % de retards, 1,22 million de transactions
de marché. Je vais vous montrer d'où viennent ces chiffres et comment leur fiabilité
est garantie. »*

## Minute 1-2 — La qualité des données (le cœur du projet)

**Montrer** : cliquer sur la page **« Monitoring qualité »**.
**Dire** : *« La qualité n'est pas une promesse : ce sont 41 contrôles automatisés,
exécutés à chaque run. La jauge montre le taux de réussite ; les barres le détail par
couche technique. Toute donnée corrigée est tracée — 22 règles identifiées à l'audit. »*
**Pointer** : la jauge (95,05 %), les barres par couche.

## Minute 2-3 — Les prévisions (le ML)

**Montrer** : page **« Prévisions ML »** → dans la segmentation `serie`, sélectionner
`TOTAL` → la courbe se met à jour.
**Dire** : *« Les modèles prévoient 90 jours à l'avance : le chiffre d'affaires par
catégorie, et la consommation électrique. Chaque courbe est accompagnée de son
intervalle d'incertitude — un modèle honnête montre ce qu'il ne sait pas. »*
**Pointer** : les 3 courbes (yhat + bornes), le tableau des métriques (WAPE).

## Minute 3-4 — L'orchestration (l'industrialisation)

**Montrer** : `http://localhost:8280` → la liste des DAGs.
**Dire** : *« Tout est automatisé : 5 workflows Airflow planifiés. Chaque étape est
supervisée, rejouable, et son résultat est contrôlé — c'est ce qui rend la plateforme
exploitable au quotidien sans moi. »*
**Pointer** : `dag_04_silver_transform` (vert), `dag_07_ml_train` (hebdomadaire).

## Minute 4-5 — Le code (la méthode)

**Montrer** : VSCode sur `spark_jobs/silver_olist.py` (un bloc commenté).
**Dire** : *« Chaque ligne de code explique POURQUOI elle existe, en français et en
anglais, avec sa procédure de vérification — un membre débutant de l'équipe peut
reprendre et rejouer le pipeline à la main. C'est ce qui rend le projet durable. »*
**Pointer** : un commentaire « POURQUOI / WHY ».

---

## ⚡ Plans B (si quelque chose ne répond pas)

| Problème | Solution en 10 secondes |
|---|---|
| Power BI affiche une erreur à l'actualisation | Les chiffres affichés sont ceux du dernier chargement ✅ — **ne pas actualiser pendant la démo** (préférer les captures figées) |
| Airflow ne s'ouvre pas | Redémarrer Docker : `docker desktop restart` — mais en priorité, **revenir aux slides** (la slide 13 raconte justement ces incidents) |
| Une page Power BI est vide | Filtres croisés → volet Filtres → « Effacer les filtres » |
| Plus rien ne répond | Slide 17 (comptages de référence) + parler du code GitHub |

**Règle d'or** : la démo est un bonus — **les slides suffisent**. En cas de souci,
raconter la panne calmement (c'est même un bon exemple de la slide 13 « Enjeux et
leçons ») et poursuivre.

---

## Les 3 phrases à ne pas oublier

1. *« La donnée n'est fiable que si le processus qui la produit l'est lui-même. »*
2. *« Chaque décision est documentée : Pourquoi, Comment, Vérification — en français
   et en anglais. »*
3. *« Les chiffres que je présente sont mesurés en base, pas estimés. »*
