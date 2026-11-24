{{ config(materialized='view') }}

-- Les sources qui viennent de SORTIR du dashboard « Sources a relancer » parce
-- qu'elles ont de nouveau inscrit : elles etaient a relancer au calcul
-- precedent (inactive, en_baisse ou jamais_demarree), elles ne le sont plus au
-- calcul du jour, et au moins une inscription est arrivee entre les deux. Sert
-- l'alerte Slack de felicitation dans #partenaire_a_relancer (demande du
-- 2026-11-24).
--
-- PAS D'HISTORIQUE DES STATUTS : le statut precedent est RECALCULE, avec les
-- memes regles (macro activite_sources_au), a la date du calcul precedent. Le
-- refactor a ete verifie neutre : la macro au 2026-11-23 rend la table de la
-- nuit a l'identique, statuts compris.
--
-- LES DATES DE CALCUL. Le compte Snowflake est a l'heure de Los Angeles : le
-- run de 01:00 (Paris) calcule avec la date de la veille. La date du calcul se
-- lit donc dans la table (derniere inscription + jours sans inscription, la
-- meme sur toutes les lignes). Le run passe du lundi au vendredi : le calcul
-- du dimanche (run du lundi) se compare a celui du jeudi, pour ne perdre
-- aucune inscription du week-end.
--
-- Une sortie SANS nouvelle inscription n'y est pas : une source en_baisse dont
-- la fenetre de l'an dernier glisse, une source archivee, une inactive passee
-- dormante. Ce n'est pas une relance qui a marche.
--
-- Meme perimetre que analytics.sources_a_relancer : PMI et partenaires locaux.

with aujourdhui as (
    select * from {{ ref('activite_sources') }}
),

dates as (
    select
        date_calcul,
        dateadd(day, iff(dayofweekiso(date_calcul) = 7, -3, -1), date_calcul) as date_calcul_precedent
    from (
        select max(dateadd(day, jours_sans_inscription, date_derniere_inscription)) as date_calcul
        from aujourdhui
    )
),

-- les statuts tels qu'ils etaient au calcul precedent (meme expression que
-- date_calcul_precedent ci-dessus, la macro ne voit pas les CTE de ce modele)
{%- set date_precedente -%}
(select dateadd(day, iff(dayofweekiso(d) = 7, -3, -1), d)
 from (select max(dateadd(day, jours_sans_inscription, date_derniere_inscription)) as d
       from {{ ref('activite_sources') }}))
{%- endset %}
precedent as (
    {{ activite_sources_au(date_precedente) }}
)

select
    d.date_calcul,
    d.date_calcul_precedent,
    a.source_id,
    a.source_name                           as source,
    a.channel                               as canal,
    a.departement,
    a.project_label                         as financeur,
    p.statut                                as statut_precedent,
    p.statut_libelle                        as statut_precedent_libelle,
    a.statut,
    a.statut_libelle,
    a.nb_inscriptions_total - p.nb_inscriptions_total as nb_inscriptions_depuis,
    p.date_derniere_inscription             as date_derniere_inscription_precedente,
    a.date_derniere_inscription,
    a.email_contact_principal
from aujourdhui as a
cross join dates as d
inner join precedent as p
    on p.source_id = a.source_id
where p.statut in ('inactive', 'en_baisse', 'jamais_demarree')
    and a.statut not in ('inactive', 'en_baisse', 'jamais_demarree')
    and a.channel in ('pmi', 'local_partner')
    and a.date_derniere_inscription > d.date_calcul_precedent
