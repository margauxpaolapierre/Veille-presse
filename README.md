# Veille presse — presse nationale & PQR

Collecteur de métadonnées RSS (titre, chapô, date, source, lien) sur
**87 sources** : 35 titres nationaux, 52 titres de presse quotidienne régionale.
Il ne télécharge jamais le texte intégral des articles.

Il produit un `digest/latest.json` que Claude lit deux fois par jour pour
rédiger les bulletins.

## Ce que le digest contient

Pour chacune des deux dimensions (`national`, `pqr`) :

| Champ | Contenu |
|---|---|
| `sujets` | Sujets classés par **nombre de sources distinctes** qui les mentionnent, avec `nouveau` et `delta` par rapport au passage précédent |
| `reprises` | Articles quasi identiques regroupés — repère les dépêches AFP republiées telles quelles |
| `ue` | Articles UE / Commission européenne. `tier: strong` = terme sans ambiguïté, `weak` = à vérifier |
| `presidentielle_core` | Terme de présidentielle, ou personnalité **+** terme de course |
| `presidentielle_personnalites` | Personnalité citée seule, sans contexte électoral |

## Installation (10 minutes, aucune ligne de commande)

1. Sur GitHub : **New repository**, nom `veille-presse`, visibilité **Public**.
   Contre-intuitif mais c'est le bon choix ici : le dépôt ne contient que des
   titres de presse déjà publics et ta liste de sources — aucune donnée
   personnelle. En échange : minutes Actions illimitées, et surtout Claude peut
   cloner le dépôt sans identifiants à chaque bulletin. En privé, il faudrait
   connecter ton compte GitHub à Claude et autoriser le dépôt.
2. **Add file → Upload files** : déposer tout le contenu de ce dossier, en
   conservant l'arborescence (`.github/workflows/collecte.yml` inclus).
3. Onglet **Actions** → *I understand my workflows, go ahead and enable them*.
4. **Actions → Collecte veille presse → Run workflow** pour un premier passage.
5. Vérifier que `digest/latest.json` est apparu, puis **donner l'URL du dépôt à
   Claude**. Il lit le champ `sources_muettes` et corrige les flux défaillants.

Ensuite, plus rien à faire : la collecte tourne toutes les 2 heures, même
ordinateur éteint (~12 passages/jour × 1 min).

## Réglages

- `feeds.yaml` — ajouter ou retirer un titre. Si le flux RSS natif meurt, le
  collecteur bascule **automatiquement** sur Google Actualités (`site:domaine`),
  d'où le champ `domain` à renseigner pour chaque source.
- `keywords.yaml` — le bloc `presidentielle.personnalites` est **le seul à
  rafraîchir régulièrement**, au fil de l'installation du champ des prétendants.
- `ue.exclude` écarte les faux amis : championnat d'Europe, Europe 1, et le
  Conseil de l'Europe / la CEDH, qui ne relèvent pas de l'Union européenne.

## En local (facultatif)

```bash
pip install -r requirements.txt
python collect.py --check     # santé des 87 flux, n'écrit rien
python collect.py             # collecte + digest
python collect.py --slot soir # force la fenêtre du soir
```

## Fenêtres de collecte

- **matin** : la veille 17h → maintenant
- **soir** : le jour même 7h → maintenant

Déduites de l'heure si `--slot` n'est pas précisé. Fuseau Europe/Paris, heure
d'été gérée.
