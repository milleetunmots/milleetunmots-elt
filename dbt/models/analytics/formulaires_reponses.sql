{{ config(materialized='view') }}

-- Taux de reponse aux deux questionnaires envoyes aux parents : une ligne par
-- famille et par questionnaire recu, avec la reponse ou non.
--
-- Demande du 2026-12-04 : savoir quelle part des parents repondrait a des
-- questions de pratiques parentales (ecrans...) posees dans ces questionnaires,
-- pour une mesure d'impact restituee aux partenaires par departement.
--
-- LE QUESTIONNAIRE INITIAL est la page de l'application app.1001mots.org/fi/...,
-- envoyee par SMS juste apres l'inscription depuis le 2026-03-27
-- (var enrollment_form_start_date). Il ecrit enrollment_reasons, is_bilingual et
-- second_language sur child_supports. Avant cette date c'etait un Typeform, dont
-- les reponses ne sont pas dans l'entrepot : pas de taux possible.
--   recu    = la famille a recu le SMS qui porte le lien /fi/ (fact.sms)
--   repondu = une modification de l'un de ces champs faite par le parent
--             (versions sans auteur), au plus tot la veille de l'envoi.
--
-- LE QUESTIONNAIRE DE MI-PARCOURS n'est pas un SMS a part : la note de 0 a 10,
-- la reaction et le commentaire (parents.mid_term_*) sont demandes sur la page
-- de CHOIX DU MODULE 4. Le recevoir, c'est donc etre encore accompagne a ce
-- stade : les familles desengagees avant ne sont pas au denominateur.
--   recu    = le choix du module 4 a ete ouvert pour un enfant de la famille
--   repondu = mid_term_rate modifie par un parent de la famille (versions sans
--             auteur), entre la veille et 60 jours apres l'ouverture.
--
-- PIEGE : le SMS « Comment ca se passe pour vous et votre enfant avec les
-- livres ? » ressemble a un questionnaire de mi-parcours et n'en est pas un (les
-- notes arrivent 74 jours apres lui, en mediane). Le prendre pour denominateur
-- donne 37 % au lieu de 45 %, et un faux arret des reponses en octobre 2026.
-- La carte certifiee 338 du Metabase, qui affiche 0 % pour toutes les cohortes
-- depuis 2025, est cassee : ne pas s'y caler.
--
-- Seules comptent les reponses saisies par le parent : une note reportee par
-- une accompagnante (versions avec auteur) n'est pas une reponse au
-- questionnaire. Les versions et les choix de module sont lus a la source, pour
-- garder l'heure : le staging ne garde que la date et pas l'auteur.
--
-- est_mesurable exclut les envois de moins de 14 jours, encore en train de
-- recevoir leurs reponses (initial : presque tout dans la semaine ; mi-parcours
-- : 20 heures en mediane).
--
-- Departement = celui de l'adresse de la famille (fact.mecene), et a cote
-- celui de la source d'inscription, qui est celui du partenaire.

with versions as (
    select
        item_type,
        item_id::string as item_id,
        created_at,
        whodunnit,
        object_changes::string as object_changes
    from {{ source('mots_app', 'versions') }}
),

children as (
    select * from {{ ref('stg_1001mots_app__children') }}
),

parents_familles as (
    select family_id, parent1_id as parent_id from children where parent1_id is not null
    union
    select family_id, parent2_id from children where parent2_id is not null
),

-- Questionnaire initial ---------------------------------------------------

initial_envois as (
    select
        family_id::string as family_id,
        min(date_occurred)::timestamp_ntz as date_envoi
    from {{ ref('sms') }}
    where body ilike '%app.1001mots.org/fi/%'
      and family_id is not null
    group by 1
),

initial_reponses as (
    select
        item_id as family_id,
        created_at::timestamp_ntz as date_reponse
    from versions
    where item_type = 'ChildSupport'
      and whodunnit is null
      and (
          object_changes ilike '%"enrollment_reasons"%'
          or object_changes ilike '%"is_bilingual"%'
          or object_changes ilike '%"second_language"%'
      )
),

initial as (
    select
        e.family_id,
        'Initial' as formulaire,
        e.date_envoi,
        min(r.date_reponse) as date_reponse
    from initial_envois e
    left join initial_reponses r
        on r.family_id = e.family_id
       and r.date_reponse >= dateadd(day, -1, e.date_envoi)
       and r.date_reponse < dateadd(day, 60, e.date_envoi)
    group by 1, 2, 3
),

-- Questionnaire de mi-parcours --------------------------------------------

mi_parcours_envois as (
    select
        ch.family_id,
        min(m.created_at)::timestamp_ntz as date_envoi
    from {{ source('mots_app', 'children_support_modules') }} m
    inner join children ch
        on ch.child_id = m.child_id::string
    where m.module_index = 4
      and m._sdc_deleted_at is null
    group by 1
),

mi_parcours_reponses as (
    select
        pf.family_id,
        v.created_at::timestamp_ntz as date_reponse
    from versions v
    inner join parents_familles pf
        on pf.parent_id = v.item_id
    where v.item_type = 'Parent'
      and v.whodunnit is null
      and v.object_changes ilike '%"mid_term_rate"%'
),

mi_parcours as (
    select
        e.family_id,
        'Mi-parcours' as formulaire,
        e.date_envoi,
        min(r.date_reponse) as date_reponse
    from mi_parcours_envois e
    left join mi_parcours_reponses r
        on r.family_id = e.family_id
       and r.date_reponse >= dateadd(day, -1, e.date_envoi)
       and r.date_reponse < dateadd(day, 60, e.date_envoi)
    group by 1, 2, 3
),

-- Departement -------------------------------------------------------------

departements as (
    select
        family_id,
        max(nullif(trim(departement), '')) as departement,
        max(nullif(trim(source_department), '')) as departement_source
    from {{ ref('mecene') }}
    group by 1
),

formulaires as (
    select * from initial
    union all
    select * from mi_parcours
)

select
    f.family_id,
    f.formulaire,
    f.date_envoi,
    date_trunc('month', f.date_envoi)::date as mois_envoi,
    f.date_reponse,
    f.date_reponse is not null as a_repondu,
    datediff(hour, f.date_envoi, f.date_reponse) as delai_reponse_heures,
    f.date_envoi < dateadd(day, -14, current_date) as est_mesurable,
    coalesce(d.departement, 'Inconnu') as departement,
    coalesce(d.departement_source, 'Inconnu') as departement_source
from formulaires f
left join departements d
    on d.family_id = f.family_id
