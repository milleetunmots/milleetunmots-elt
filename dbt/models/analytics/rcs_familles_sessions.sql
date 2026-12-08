{{ config(materialized='table') }}

-- Une ligne par famille et par session d'appel terminee dont le statut est
-- renseigne, avec ce que la famille a fait des RCS recus dans les 28 jours
-- precedant la session. Sert l'onglet « Programme » du dashboard « Le RCS dans
-- le programme » : les familles qui ouvrent leurs RCS decrochent-elles plus ?
--
-- MEMES DENOMINATEURS QUE LES AUTRES DASHBOARDS D'APPELS (skill
-- analyse-cohorte) : une ligne par famille x session, jamais par enfant ;
-- seules les sessions terminees ; seuls les statuts renseignes. Les cohortes
-- exclues des analyses sont deja hors de fact.super_table.
--
-- LA LECTURE DES RCS (lecture_rcs) n'est posee que si elle a un sens :
--   - session demarree a partir du 10 aout 2026, soit 28 jours apres le debut
--     des accuses de lecture (13 juillet 2026) ;
--   - au moins 3 RCS envoyes sur ces 28 jours a un parent de la famille DONT
--     LE TELEPHONE REND LA LECTURE VISIBLE (analytics.rcs_parents). Les autres
--     RCS ne comptent pas : un telephone sans RCS, ou dont l'accuse de lecture
--     est coupe, donnerait « Aucun RCS ouvert » a une famille qui lit tout.
-- Sinon elle est vide. C'est le cas de presque toutes les sessions 0, qui
-- arrivent au demarrage de la cohorte, avant les premiers RCS, et des
-- familles dont aucun parent n'a ce type de telephone (pres d'une sur deux).
--
-- C'EST UN CONSTAT, PAS UN EFFET. Une famille qui ouvre ses messages est une
-- famille plus disponible : elle decroche plus, RCS ou pas.
--
-- Un parent a la lecture visible des qu'il a ouvert un RCS une fois sur toute
-- la periode : « Aucun RCS ouvert » designe donc des parents qui lisent
-- parfois mais n'ont rien ouvert dans les 28 jours, pas des parents qui n'ont
-- jamais rien ouvert -- ceux-la sont indiscernables d'un accuse coupe.

with familles as (
    select
        super_table.family_id,
        super_table.cohort_name,
        max(cohortes.date_started)          as date_debut_cohorte,
        max(super_table.call_0_status)      as statut_0,
        max(super_table.call1_status)       as statut_1,
        max(super_table.call2_status)       as statut_2,
        max(super_table.call3_status)       as statut_3,
        max(super_table.has_booking_call0)  as rdv_0,
        max(super_table.has_booking_call1)  as rdv_1,
        max(super_table.has_booking_call2)  as rdv_2,
        max(super_table.has_booking_call3)  as rdv_3,
        max(cohortes.date_call0_start)      as debut_0,
        max(cohortes.date_call0_end)        as fin_0,
        max(cohortes.date_call1_start)      as debut_1,
        max(cohortes.date_call1_end)        as fin_1,
        max(cohortes.date_call2_start)      as debut_2,
        max(cohortes.date_call2_end)        as fin_2,
        max(cohortes.date_call3_start)      as debut_3,
        max(cohortes.date_call3_end)        as fin_3
    from {{ ref('super_table') }} as super_table
    inner join {{ ref('child') }} as enfants
        on enfants.child_id = super_table.child_id
    inner join {{ ref('groups') }} as cohortes
        on cohortes.group_id::string = enfants.group_id
    group by 1, 2
),

sessions as (
    select family_id, cohort_name, date_debut_cohorte, 0 as session, statut_0 as statut_appel, rdv_0 as rdv, debut_0 as date_debut_session, fin_0 as date_fin_session from familles
    union all
    select family_id, cohort_name, date_debut_cohorte, 1, statut_1, rdv_1, debut_1, fin_1 from familles
    union all
    select family_id, cohort_name, date_debut_cohorte, 2, statut_2, rdv_2, debut_2, fin_2 from familles
    union all
    select family_id, cohort_name, date_debut_cohorte, 3, statut_3, rdv_3, debut_3, fin_3 from familles
),

sessions_terminees as (
    select *
    from sessions
    where date_fin_session <= convert_timezone('Europe/Paris', current_timestamp())::date
      and nullif(trim(statut_appel), '') is not null
),

parents as (
    select family_id, parent1_id as parent_id
    from {{ ref('child') }}
    where parent1_id is not null
    union
    select family_id, parent2_id as parent_id
    from {{ ref('child') }}
    where parent2_id is not null
),

-- les RCS des seuls parents dont le telephone rend la lecture visible
rcs as (
    select messages.parent_id, messages.date_envoi, messages.issue
    from {{ ref('messages_rcs_sms') }} as messages
    inner join {{ ref('rcs_parents') }} as telephones
        on telephones.parent_id = messages.parent_id
    where messages.is_accuses_exploitables
      and telephones.telephone = 'RCS, lecture visible'
),

lecture as (
    select
        sessions_terminees.family_id,
        sessions_terminees.cohort_name,
        sessions_terminees.session,
        count(rcs.date_envoi)                   as nb_rcs_avant_session,
        count_if(rcs.issue = 'Ouvert')          as nb_rcs_ouverts_avant_session
    from sessions_terminees
    left join parents
        on parents.family_id = sessions_terminees.family_id
    left join rcs
        on rcs.parent_id = parents.parent_id
        and rcs.date_envoi >= dateadd(day, -28, sessions_terminees.date_debut_session)
        and rcs.date_envoi < sessions_terminees.date_debut_session
    group by 1, 2, 3
)

select
    sessions_terminees.family_id,
    sessions_terminees.cohort_name                              as cohorte,
    sessions_terminees.date_debut_cohorte,
    sessions_terminees.session,
    sessions_terminees.date_debut_session,
    sessions_terminees.date_fin_session,
    sessions_terminees.statut_appel,
    sessions_terminees.statut_appel = 'OK'                      as is_appel_ok,
    -- la famille a pris rendez-vous pour cet appel (prise de rendez-vous en
    -- ligne, ouverte a toutes les accompagnantes le 19 octobre 2026)
    coalesce(sessions_terminees.rdv, 0) = 1                     as is_rdv_pris,
    lecture.nb_rcs_avant_session,
    lecture.nb_rcs_ouverts_avant_session,
    sessions_terminees.date_debut_session >= '2026-08-10'
        and lecture.nb_rcs_avant_session >= 3                   as is_lecture_mesurable,
    case
        when not (sessions_terminees.date_debut_session >= '2026-08-10'
                  and lecture.nb_rcs_avant_session >= 3) then null
        when lecture.nb_rcs_ouverts_avant_session = 0 then 'Aucun RCS ouvert'
        when lecture.nb_rcs_ouverts_avant_session * 2 < lecture.nb_rcs_avant_session
            then 'Moins de la moitié ouverts'
        else 'La moitié ou plus ouverts'
    end                                                         as lecture_rcs
from sessions_terminees
inner join lecture
    on lecture.family_id = sessions_terminees.family_id
    and lecture.cohort_name = sessions_terminees.cohort_name
    and lecture.session = sessions_terminees.session
