with am as (
    select *
    from {{ ref('stg_1001mots_app__aircall_messages') }}
),

ac as (
    select *
    from {{ ref('stg_1001mots_app__aircall_calls') }}
),

g as (
    select *
    from {{ ref('groups') }}
),

at as (
    select *
    from {{ source('seed', 'analyse_transcript') }}
),

asup as (
    select *
    from {{ source('seed', 'analyse_supervision') }}
),

-- Segmentation qualitative des appels : 1 ligne par appel, clé = id_appel.
--
-- Produite par admin/segment_appels_llm.py (grille à six critères appliquée aux
-- transcriptions anonymisées), et contenant aussi les 300 notes posées à la main
-- qui vivaient dans le seed segmentation_appel — ce seed reste dans le dépôt
-- comme archive de cette campagne manuelle, mais n'alimente plus ce modèle.
--
-- La table est en ajout seul : renoter un appel y empile une seconde ligne.
-- Le qualify ne garde que la note la plus récente, donc la dernière grille
-- appliquée. Pour comparer deux grilles entre elles, lire la table directement
-- et filtrer sur prompt_hash.
seg as (
    select *
    from {{ source('fact_anonymised', 'aircall_segmentation') }}
    qualify row_number() over (partition by id_appel order by date_traite desc) = 1
),

st as (
    select *
    from {{ ref('super_table') }}
),

au as (
    select *
    from {{ ref('stg_1001mots_app__admin_users') }}
),

base as (
    select
        family_id,
        cohort_name,
        supporter_name,
        0 as call_session,
        call_0_status as call_status,
        is_call0_goals as is_call_goals
    from st
    --where replace(call_0_status, ' ', '') != ''
    where call_0_status is not null and call_0_status != ''
    union all
    select
        family_id,
        cohort_name,
        supporter_name,
        1 as call_session,
        call1_status as call_status,
        is_call1_goals as is_call_goals
    from st
    --where replace(call1_status, ' ', '') != ''
    where call1_status is not null and call1_status != ''
    union all
    select
        family_id,
        cohort_name,
        supporter_name,
        2 as call_session,
        call2_status as call_status,
        is_call2_goals as is_call_goals
    from st
    --where replace(call2_status, ' ', '') != ''
    where call2_status is not null and call2_status != ''
    union all
    select
        family_id,
        cohort_name,
        supporter_name,
        3 as call_session,
        call3_status as call_status,
        is_call3_goals as is_call_goals
    from st
    --where replace(call3_status, ' ', '') != ''
    where call3_status is not null and call3_status != ''
),

g_base as (
    select
        group_id,
        group_name,
        0 as call_session,
        date_call0_start as started_at,
        date_call0_end as ended_at,
        is_excluded_from_analytics
    from g
    union all
    select
        group_id,
        group_name,
        1 as call_session,
        date_call1_start as started_at,
        date_call1_end as ended_at,
        is_excluded_from_analytics
    from g
    union all
    select
        group_id,
        group_name,
        2 as call_session,
        date_call2_start as started_at,
        date_call2_end as ended_at,
        is_excluded_from_analytics
    from g
    union all
    select
        group_id,
        group_name,
        3 as call_session,
        date_call3_start as started_at,
        date_call3_end as ended_at,
        is_excluded_from_analytics
    from g
),

final as (
select
    --ac.call_id,
    base.cohort_name,
    base.supporter_name,
    base.call_session,
    base.call_status,
    base.family_id,
    base.is_call_goals,
    max(ac.duration) as max_duration,
    max(ac.duration) > 400 as is_real_call,
    sum(case when ac.direction = 'outbound' then 1 else 0 end) as nb_of_calls_sent,
    sum(case when ac.direction = 'inbound' then 1 else 0 end) as nb_of_calls_received,
    sum(case when ac.direction = 'inbound' and ac.answered = true then 1 else 0 end) as nb_of_calls_received_answered,
    sum(case when ac.duration > 400 and ac.direction = 'outbound' then 1 else 0 end) as nb_of_real_calls_sent,
    sum(case when ac.duration > 400 and ac.direction = 'inbound' then 1 else 0 end) as nb_of_real_calls_received--,
    --count(distinct am.call_id) as nb_of_messages_sent
from base
left join g_base
    on base.cohort_name = g_base.group_name
    and base.call_session = g_base.call_session
left join ac
    on ac.date_started between g_base.started_at and g_base.ended_at
    and base.family_id = ac.child_support_id
--left join am
--    on am.date_created between g_base.started_at - 2 and g_base.ended_at
--    and base.family_id = am.child_support_id
where not is_excluded_from_analytics
and g_base.ended_at <= current_date
and ac.duration > 2
group by 1,2,3,4,5,6
)

select
    final.* exclude (supporter_name),

    -- Accompagnante : celle qui a passé (ou reçu) l'appel retenu, lue sur
    -- aircall_calls.caller_id, et non celle à qui la fiche de suivi est
    -- affectée aujourd'hui — elles diffèrent sur ~6 % des lignes (remplacement,
    -- réaffectation après coup). Repli sur l'accompagnante de la fiche quand
    -- l'appel n'est pas rattaché à un admin user.
    coalesce(au.email, final.supporter_name) as supporter_name,
    -- Affectation actuelle de la fiche (super_table.supporter_name).
    final.supporter_name as fiche_supporter_name,

    ac.call_id,
    ac.date_started as date_call_started,
    ac.asset_url,
    -- Tags poses par l'accompagnante dans Aircall (« Appel "pepite" », « parent
    -- n'a pas donne son accord »...), a plat pour qu'un tableau les affiche.
    nullif(array_to_string(ac.tags, ' | '), '') as call_tags,
    at.appel_entier,
    at.accord_parent,
    at.pm_presente,
    at.pm_question_posee,
    at.pm_co_construite,
    at.pm_idee_accompagnante,
    at.pm_liee_sujet_parent,
    at.pm_pratiques_creusees,
    asup.niveau_appel,

    -- Accord d'enregistrement, évalué avant tout le reste.
    --
    -- Deux valeurs : « accord » ou « pas_d_accord ». C'est la condition d'accès
    -- à la grille : sans accord, aucun critère n'est noté, le flag vaut
    -- SANS_ACCORD et les colonnes segmentation_c1 à c6 sont NULL — pas 0. Un
    -- zéro se mêlerait aux moyennes et ferait passer pour mauvaise une
    -- accompagnante qu'on n'a pas le droit d'évaluer.
    --
    -- « pas_d_accord » ne distingue pas le refus de la demande jamais faite ni
    -- de la réponse ambiguë : le besoin est binaire — a-t-on le droit
    -- d'analyser cet appel — et qualifier l'absence demandait au modèle un
    -- jugement de plus sur l'élément le moins observable de la transcription.
    -- En cas de doute, c'est « pas_d_accord ».
    --
    -- segmentation_accord_verbatim porte la demande et la réponse citées, pour
    -- qu'une vérification ne demande pas de réécouter l'enregistrement.
    --
    -- NULL sur les 300 notes manuelles : cette campagne est antérieure à la
    -- vérification de l'accord.
    seg.accord_enregistrement as segmentation_accord_enregistrement,
    seg.accord_verbatim       as segmentation_accord_verbatim,

    -- Segmentation de l'appel (seed segmentation_appel)
    seg.flag                as segmentation_flag,
    seg.score               as segmentation_score,
    seg.c1                  as segmentation_c1,
    seg.c2                  as segmentation_c2,
    seg.c3                  as segmentation_c3,
    seg.c4                  as segmentation_c4,
    seg.c5                  as segmentation_c5,
    seg.c6                  as segmentation_c6,
    seg.nb_q_ouvertes       as segmentation_nb_q_ouvertes,
    seg.nb_q_fermees        as segmentation_nb_q_fermees,
    seg.nb_reformulations   as segmentation_nb_reformulations,
    seg.origine_pm          as segmentation_origine_pm,
    -- Libelles en clair : le jargon de la grille est traduit a l'affichage
    -- (macro clarifier_libelles), separateur « · » au lieu de « | ».
    {{ clarifier_libelles('seg.manques') }} as segmentation_manques,
    seg.verbatim_cle        as segmentation_verbatim_cle,
    seg.origine_note        as segmentation_origine_note,
    seg.modele              as segmentation_modele,
    -- Ajouts du 2026-12-01 (retours de la coordinatrice). NULL sur les notes
    -- anterieures : ces colonnes n'existent que depuis la grille 604eedba.
    -- points_forts est le pendant de manques ; type_appel met a part les
    -- familles a pratiques avancees (flag PRATIQUES_AVANCEES, criteres NULL) ;
    -- appel_complet = false donne le flag INCOMPLET ; nb_enregistrements > 1
    -- quand l'entretien a ete recolle a partir de plusieurs appels du meme jour.
    {{ clarifier_libelles('seg.points_forts') }} as segmentation_points_forts,
    seg.type_appel          as segmentation_type_appel,
    seg.appel_complet       as segmentation_appel_complet,
    seg.nb_enregistrements  as segmentation_nb_enregistrements,
    seg.pm_precedente       as segmentation_pm_precedente,
    -- Le score rapporte a son maximum : 12, ou 10 quand C6 n'est pas note
    -- (absence de petite mission adaptee). C'est lui qu'il faut trier et
    -- moyenner, pas segmentation_score, qui n'a plus un denominateur unique.
    seg.score_pct           as segmentation_score_pct,
    -- La note vient-elle de la grille en vigueur ? La grille en vigueur est
    -- celle de la derniere note ecrite par le modele : pas d'empreinte en dur a
    -- changer a chaque retouche du prompt. Le dashboard qualite ne montre que
    -- ces lignes, pour ne jamais meler deux grilles dans une meme liste.
    seg.prompt_hash         as segmentation_prompt_hash,
    coalesce(seg.prompt_hash = (
        select prompt_hash
        from {{ source('fact_anonymised', 'aircall_segmentation') }}
        where origine_note = 'llm'
        order by date_traite desc
        limit 1
    ), false)               as segmentation_is_grille_courante,
    case when seg.id_appel is not null then 1 else 0 end as has_segmentation,

    row_number() over (partition by final.family_id, final.call_session order by ac.date_started) as call_number
from final
left join g_base
    on final.cohort_name = g_base.group_name
    and final.call_session = g_base.call_session
left join ac
    on final.family_id = ac.child_support_id
    and final.max_duration = ac.duration
    and ac.date_started between g_base.started_at and g_base.ended_at
left join at
    on ac.call_id = at.call_id
left join asup
    on ac.call_id = asup.call_id
left join seg
    on ac.call_id = seg.id_appel
left join au
    on ac.caller_id = au.supporter_id
qualify call_number = 1
