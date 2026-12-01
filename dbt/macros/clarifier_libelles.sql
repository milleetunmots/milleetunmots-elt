{#
    Traduit le jargon de la grille de notation dans les libelles que le modele
    ecrit en clair (manques, points forts), pour la coordinatrice.

    Pourquoi ici et pas dans le prompt : le texte de la grille porte son
    empreinte (prompt_hash). Le changer en cours de passe ferait renoter tout ce
    qui est deja note, et viderait le dashboard qualite, qui n'affiche que la
    grille en vigueur. La traduction a l'affichage vaut pour les notes passees
    comme pour les suivantes. A la prochaine vraie revision de la grille,
    reporter ces termes dans le prompt et garder cette macro pour l'historique.

    Les motifs sont appliques dans l'ordre, du plus long au plus court, sans
    tenir compte de la casse. Liste etablie le 2026-12-01 sur les 400 premieres
    notes de la grille 272947ea, a la demande de la coordinatrice.
#}
{% macro clarifier_libelles(colonne) %}
    {%- set traductions = [
        ("questions? fermées et soufflées", "questions fermées qui suggèrent la réponse"),
        ("questions? (fermées )?qui soufflent( la réponse| réponses?)?", "questions qui suggèrent la réponse"),
        ("question qui souffle( la réponse)?", "question qui suggère la réponse"),
        ("relances qui soufflent( la réponse)?", "relances qui suggèrent la réponse"),
        ("relances parfois soufflées", "relances qui suggèrent parfois la réponse"),
        ("fermées qui soufflent( la réponse)?", "questions fermées qui suggèrent la réponse"),
        ("soufflées", "suggérées"),
        ("soufflée", "suggérée"),
        ("soufflés", "suggérés"),
        ("soufflé", "suggéré"),
        ("reformulations jamais annoncées", "reformulations jamais explicites"),
        ("reformulations peu annoncées", "reformulations peu explicites"),
        ("reformulations annoncées", "reformulations explicites"),
        ("reformulation annoncée", "reformulation explicite"),
        ("synthèse annoncée", "synthèse explicite"),
        ("non annoncées?", "non explicite"),
        ("ni annoncées", "ni explicites"),
        ("jamais annoncées?", "jamais explicite"),
        ("non opérationnalisée", "sans le comment ni le quand"),
        ("peu opérationnalisée", "peu précisée (comment, quand)"),
        ("opérationnalisée", "précisée (comment, quand)"),
        ("conseils( longuement)? déroulés( longuement| en monologue)?", "longs conseils sans échange"),
        ("transition (laissant|qui laisse) la main", "passage à l'action laissé au parent"),
        ("transition ouverte vers l'action", "passage à l'action proposé au parent"),
        ("transition vers", "passage vers"),
        ("sans transition", "sans amener l'action"),
        ("la transition", "le passage à l'action"),
        ("transition", "passage à l'action"),
        ("déroulés", "enchaînés"),
        ("inventaire de questions fermées", "série de questions fermées"),
        ("rafales de", "séries de"),
        ("rafale de", "série de"),
        ("en rafales?", "en série"),
        ("échos", "simples reprises de mots"),
        ("écho", "simple reprise de mots"),
        ("[|]", " · "),
    ] -%}
    {%- set ns = namespace(expr=colonne) -%}
    {%- for motif, traduction in traductions -%}
        {%- set ns.expr = "regexp_replace(" ~ ns.expr ~ ", '" ~ motif | replace("'", "''")
                          ~ "', '" ~ traduction | replace("'", "''") ~ "', 1, 0, 'i')" -%}
    {%- endfor -%}
    {{ ns.expr }}
{%- endmacro %}
