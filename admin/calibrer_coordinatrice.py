"""
Rejoue la grille sur les appels notes par la coordinatrice et mesure l'accord.

    python admin/calibrer_coordinatrice.py [--model opus] [--sortie notes.json]

Le jeu de reference est admin/calibration/coordinatrice_2026-12.csv : 18 appels
qu'elle a ecoutes et notes critere par critere en regard des notes de
l'ancienne grille (colonnes ia_*, grille 96530a8b). `NA` en c6 = pas de PM,
elle ne note pas. C'est la seule reference humaine de la grille depuis le
2026-12-01 : a relancer apres TOUTE retouche du prompt, avant une passe.

Rien n'est ecrit dans l'entrepot. Un passage par appel : une note isolee bouge
de plus ou moins un point d'un passage a l'autre, lire les ecarts moyens.
"""
import argparse, os
import sys, json, csv, warnings; warnings.filterwarnings("ignore")
ICI = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ICI)
import segment_appels_llm as s
from concurrent.futures import ThreadPoolExecutor
ap = argparse.ArgumentParser(); ap.add_argument("--model", default="opus"); ap.add_argument("--sortie")
args = ap.parse_args()
ref = {r["aircall"]: r for r in csv.DictReader(open(os.path.join(ICI, "calibration", "coordinatrice_2026-12.csv")), delimiter=";")}
conn = s.sf_connect(); cur = conn.cursor()
cur.execute(f"""select regexp_substr(asset_url,'calls/([0-9]+)',1,1,'e'), family_id, call_session, call_id, duration
               from {s.SOURCE_TABLE} where regexp_substr(asset_url,'calls/([0-9]+)',1,1,'e') in ({",".join("'"+k+"'" for k in ref)})""")
cle = {r[0]: (r[1], r[2]) for r in cur.fetchall()}
print("absents de la table :", [k for k in ref if k not in cle])
todo, _ = s.fetch_todo(conn, force=True, depuis="2026-01-01")
todo["k"] = list(zip(todo.family_id, todo.call_session.fillna(-1)))
systeme, gabarit, empreinte = s.charger_prompt(); print("grille", empreinte)
cmd = s.construire_commande(systeme, args.model, "claude")
taches = []
for a, (fam, ses) in cle.items():
    sous = todo[todo.k == (fam, -1 if ses is None else ses)]
    if len(sous) == 0: print("non candidat :", a); continue
    taches.append((a, sous.iloc[0]))
def un(t):
    a, appel = t
    try:
        note, _, _ = s.appeler_cli(cmd, s.rendre(gabarit, appel))
        return a, s.ligne_resultat(appel["call_id"], appel["call_session"], note, args.model, empreinte, None, "essai", contexte=appel)
    except BaseException as e:
        return a, {"erreur": repr(e)[:200]}
out = {}
with ThreadPoolExecutor(4) as ex:
    for a, l in ex.map(un, taches): out[a] = l
if args.sortie:
    json.dump(out, open(args.sortie, "w"), ensure_ascii=False, default=str, indent=1)
print(f"{'appel':>11} ses | coordo       | ancienne IA  | nouvelle     | flag, origine, complet, enr")
for a, l in out.items():
    r = ref[a]
    f = lambda pre: " ".join((r[pre + c] if r[pre + c] != "NA" else "-") for c in ("c1","c2","c3","c4","c5","c6"))
    n = " ".join("-" if l.get(c) is None else str(l[c]) for c in ("c1","c2","c3","c4","c5","c6"))
    print(f"{a:>11} {str(l.get('numero_appel') or 0):>3} | {f('')} | {f('ia_')} | {n} | {l.get('flag')}, {l.get('origine_pm')}, {l.get('appel_complet')}, {l.get('nb_enregistrements')} {l.get('erreur','')}")
for nom, pre in (("ancienne IA", "ia_"), ("nouvelle", None)):
    print("\n" + nom + " vs coordinatrice : identiques / comparables, ecart moyen (IA - coordo)")
    for c in ("c1","c2","c3","c4","c5","c6"):
        paires = []
        for a, l in out.items():
            x = ref[a][c]; y = ref[a][pre + c] if pre else l.get(c)
            if x == "NA" or y in (None, "NA"): continue
            paires.append((int(x), int(y)))
        if paires:
            print(f"  {c}: {sum(x==y for x,y in paires)}/{len(paires)}  ecart {sum(y-x for x,y in paires)/len(paires):+.2f}")

print("\nClassement d'ensemble (part du maximum, coordinatrice puis modele) :")
def part(r):
    cs = [int(r[c]) for c in ("c1","c2","c3","c4","c5","c6") if r[c] != "NA"]
    return round(100 * sum(cs) / (2 * len(cs)))
for a, l in sorted(out.items(), key=lambda kv: -part(ref[kv[0]])):
    print(f"  {a}  coordo {part(ref[a]):>3} %  modele {str(l.get('score_pct')):>4} %  {l.get('flag')}")
