{{ config(materialized='table') }}

-- Le statut de chaque source, jour par jour : de quoi comparer l'ensemble des
-- sources entre deux dates dans le dashboard « Sources a relancer » (demande
-- du 2026-12-29). Une ligne par source et par jour.
--
-- PAS UN HISTORIQUE ENREGISTRE : chaque jour est RECALCULE avec les regles
-- d'aujourd'hui (macro activite_sources_aux_dates, la meme que
-- fact.activite_sources). Deux dates se comparent donc toujours sous les memes
-- regles, et le dernier jour rend fact.activite_sources a l'identique. Si une
-- regle change, tout l'historique change avec elle.
--
-- DEPUIS LE 1er MARS 2025 : l'historique des inscriptions commence le
-- 2024-02-28, il faut un an derriere une date pour en juger le rythme. Les
-- fenetres « un an plus tot » restent incompletes jusqu'au 2025-05-29 (90
-- jours) et au 2025-08-27 (180 jours) : avant, « Inscrit moins qu'avant » est
-- sous-detecte.
--
-- Meme perimetre que le dashboard : PMI et partenaires locaux. Hors sources
-- archivees : l'archivage n'est connu qu'a ce jour, une source archivee
-- paraitrait l'avoir toujours ete. Une source n'a de ligne qu'a partir du jour
-- de sa creation. Le financeur est celui du jour.
--
-- Table et non vue : ~240 000 lignes, recalculees en une passe a chaque run.

{%- set jours %}
select date_reference
from (
    select dateadd(day, row_number() over (order by seq4()) - 1, '2025-03-01'::date) as date_reference
    from table(generator(rowcount => 4000))
)
where date_reference <= current_date
{%- endset %}

with statuts as (
    {{ activite_sources_aux_dates(jours) }}
)

select
    date_reference              as date_statut,
    source_id,
    source_name                 as source,
    channel                     as canal,
    departement,
    project_label               as financeur,
    statut,
    statut_libelle,
    date_creation_source,
    date_derniere_inscription,
    jours_sans_inscription,
    intervalle_habituel_jours,
    nb_inscriptions_total,
    nb_inscriptions_365j
from statuts
where channel in ('pmi', 'local_partner')
    and not is_archived
    and date_reference >= date_creation_source
